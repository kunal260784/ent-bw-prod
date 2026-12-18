import importlib
import os, sys
import pyspark.sql.functions as F
import pandas as pd

# Required only when running this file directly; a no-op when imported as
# part of the PDFProject package. Remove once the package is installed.
project_root = os.path.abspath("../../")
if project_root not in sys.path:
    sys.path.append(project_root)

# Clear cached module finders so the appended path is actually scanned
importlib.invalidate_caches()


import lib.silver.silvervalidationlib
importlib.reload(lib.silver.silvervalidationlib)

import lib.silver.silverconfig
importlib.reload(lib.silver.silverconfig)

import lib.silver.silverjoinops
importlib.reload(lib.silver.silverjoinops)

import lib.silver.silverpdfextractor
importlib.reload(lib.silver.silverpdfextractor)

from lib.silver.silverjoinops import JoinSilver
from lib.silver.silverconfig import SilverConfig
from lib.silver.silverpdfextractor import SilverPDFDocExtractor

import logging

logger = logging.getLogger(__name__)


class SilverPDFValidatorPipeline:
    """The silver validation pipeline, carried over from
    silverElementValidation: config read, validation rules, source join,
    mapInPandas extraction to staging, and the staged read-back. Page-level
    text, metrics, and block/image/drawing/table counts come straight from
    the staging parquet; the V2 element stage (span flattening) lives in
    lib.silver.DDL.silverpdfcontentextractor.SilverPDFContentExtractor."""

    # mapInPandas output schema: one status row per input file
    EXTRACT_STATUS_SCHEMA = ("loadid STRING, sourcefileid STRING, filename STRING,  path STRING,                        status STRING, pages_written LONG, error STRING")

    def __init__(self, spark, env, catalog, controlTableSchema, silverTable, silverSchema, silverCatelog):

        self.spark = spark
        self.env = env
        self.catalog = catalog
        self.controlTableSchema = controlTableSchema
        self.silverTable = silverTable
        self.silverSchema = silverSchema
        self.silverCatelog = silverCatelog
        self.srctblobj = JoinSilver(self.spark, self.env, self.catalog, self.controlTableSchema, self.silverTable)
        self.slvconf = SilverConfig(spark, self.env, self.catalog, self.controlTableSchema)
        self.fallback_validation = 'fallback_validation_document'
        self.dict_list = [item.asDict() for item in self.slvconf.getSilverValidationConfig(self.fallback_validation).collect()]
        self.pymupdf_propertes = self.slvconf.getSilverPYMUPDFProperties()
        self.batch_size = self.pymupdf_propertes.get('batch_size')
        self.pdf_mode = self.pymupdf_propertes.get('pdf_mode')
        self.parquet_write_folder = self.pymupdf_propertes.get('parquet_write_folder')
        self.parquet_write_mode = self.pymupdf_propertes.get('parquet_write_mode')
        self.file_format = self.pymupdf_propertes.get('file_format')
        self.parser_type = "PDF"
        

    def validate_rules(self, df):

        logger.info("applying %d validation rule(s) to %s", len(self.dict_list), self.silverTable,
                    extra={"event": "VALIDATION_STARTED"})

        for valconfig in self.dict_list:

            library = valconfig.get('implementation_module')
            module = importlib.import_module(library)

            if module:

                validation_class = getattr(module, valconfig.get('implementation_name'))
                validator = validation_class(valconfig, self.slvconf.getSilverRejectedConfig())
                df = validator.validate(df)
            else:
                raise Exception(f"Module {library} not found")

        return df

    def withFallbackColumn(self, staged_df, status_df, col_name="fallback"):
        """Fallback parser per PAGE: 'PYMUPDF' when every '*_result'
        validation column of THAT page is PASSED, 'AI PARSER' when the page
        failed any rule — one page's failure no longer flags its siblings.
        The status dataframe (one row per document) gets a DOCUMENT-level
        rollup: 'AI PARSER' when any page of the document is flagged, or
        when the document has no staged pages at all (FAILED extraction);
        'PYMUPDF' otherwise. Returns BOTH dataframes, each carrying
        `col_name`, so each can be physicalized separately via
        SilverAppend. Run after validate_rules, which creates the
        *_result columns (validators write 'PASSED' / 'FAILED' — never
        null)."""
        result_cols = [c for c in staged_df.columns if c.endswith("_result")]
        if not result_cols:
            raise ValueError("no '*_result' columns found — run validate_rules first")

        any_failed = None
        for c in result_cols:
            cond = F.col(c) == "FAILED"
            any_failed = cond if any_failed is None else (any_failed | cond)

        # page-level flag: only the page's own rules decide
        flagged_staged = staged_df.withColumn(
            col_name,
            F.when(any_failed, F.lit("AI_PARSER")).otherwise(F.lit("PYMUPDF")))

        # document rollup for the status rows: 1 when any page is flagged
        doc_failed = (flagged_staged.groupBy("document_id")
                      .agg(F.max(any_failed.cast("int")).alias("doc_failed")))

        # left join keeps status rows whose extraction FAILED (no staged
        # pages): doc_failed is null there, coalesced to 1 -> AI_PARSER
        flagged_status = (status_df.alias("st")
                          .join(doc_failed.alias("doc"),
                                on=F.col("st.sourcefileid") == F.col("doc.document_id"),
                                how="left")
                          .select("st.*",
                                  F.when(F.coalesce(F.col("doc.doc_failed"), F.lit(1)) == 1,
                                         F.lit("AI_PARSER"))
                                   .otherwise(F.lit("PYMUPDF")).alias(col_name)))

        return flagged_staged, flagged_status

    def getSourceData(self):
        return self.srctblobj.get_join_dataframe()

    def generateStagedDataFrame(self, status_df):
        """Read back, in ONE distributed read of the staging folder, the pages
        written by a successful run — no driver-side per-file loop."""

        out_df = (self.spark.read.format(self.file_format)
                  .option("recursiveFileLookup", "true")
                  .load(self.parquet_write_folder))

        return status_df.alias('status').join(out_df.alias('act'), on=F.col('status.sourcefileid') == F.col('act.document_id'), how="inner").select("act.*")

    def makeExtractFn(self, pdf_mode, batch_size, parquet_write_folder,
                      parquet_write_mode):
        """Build the executor-side mapInPandas closure.

        The closure captures ONLY plain values — never `self`, which holds
        the SparkSession and cannot be pickled to Spark Connect workers.
        `pd` and `SilverPDFDocExtractor` are NOT imported inside the worker:
        cloudpickle ships them with the UDF from this module's namespace.
        """
        def extract_files(batches):
            out_cols = ["loadid", "sourcefileid", "filename","path",
                        "status", "pages_written", "error"]

            for batch in batches:
                results = []
                for _, file_row in batch.iterrows():
                    status = {
                        "loadid": file_row["loadid"],
                        "sourcefileid": file_row["sourcefileid"],
                        "filename": file_row["filename"],
                        "processing_method": "PYMUPDF",
                        "status": "SUCCESS",
                        "path": file_row["path"],
                        "pages_written": 0,
                        "error": None

                    }
                    try:
                        extractor = SilverPDFDocExtractor(
                            file_row, pdf_mode, batch_size,
                            parquet_write_folder, parquet_write_mode)
                        status["pages_written"] = extractor.process_batches()
                    except Exception as e:
                        status["status"] = "FAILED"
                        status["error"] = str(e)
                    results.append(status)
                yield pd.DataFrame(results, columns=out_cols)

        return extract_files

    def process_files(self, df):
        """Distribute ALL source files to executors with mapInPandas."""
        files_df = df.select("loadid", "sourcefileid", "path", "filename")

        extract_fn = self.makeExtractFn(
            self.pdf_mode,
            self.batch_size,
            self.parquet_write_folder,
            self.parquet_write_mode,
        )

        return files_df.mapInPandas(extract_fn, self.EXTRACT_STATUS_SCHEMA)
    
    def getParserConfig(self):

        return self.slvconf.getParserConfig(self.parser_type)
    


    

    