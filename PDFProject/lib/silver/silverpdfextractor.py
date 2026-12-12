import base64
import json
import pymupdf
from pyspark.sql import DataFrame
import os, sys, importlib


# Required only when running this file directly; a no-op when imported as
# part of the PDFProject package. Remove once the package is installed.
project_root = os.path.abspath("../../")
if project_root not in sys.path:
    sys.path.append(project_root)


import lib.silver.silverconfig
importlib.reload(lib.silver.silverconfig)

from lib.silver.silverconfig import SilverConfig


class SilverPDFDocExtractor:

    def __init__(self, spark,env:str,catalog: str, controlTableSchema:str,   file, mode: str ='dict', batch_size: int = 10, parquet_write_folder: str =''):
        self.env = env
        self.catalog = catalog
        self.controlTableSchema = controlTableSchema
        self.spark = spark
        self.file = file
        self.mode = mode
        self.doc = self.open_file()
        self.batch_size = batch_size
        self.parquet_write_folder = parquet_write_folder

        self.slvconf = SilverConfig(spark, self.env, self.catalog, self.controlTableSchema)

    def getCleanFile(self, file):
        return file.replace('dbfs:','')

    def open_file(self):
        return pymupdf.open(filename=self.getCleanFile(self.file.path), filetype="pdf")

    def extract_file_content(self):

        pages = []
        for pg_no, pg in enumerate(self.doc, start=1):
            page = {
                'document_id': self.file.sourcefileid,
                'load_id': self.file.loadid,
                'filename': self.file.filename,
                'page_number': pg_no,
                'page_content': pg.get_text(self.mode)
                
            }
            pages.append(page)
            if pg_no % self.batch_size == 0:
                yield (pages, self.file.loadid, self.file.sourcefileid)
                pages = []
        if pages:

            yield (pages, self.file.loadid, self.file.sourcefileid)
        
        return (pages, self.file.loadid, self.file.sourcefileid)
        
    
    def process_batches(self):

        parquet_schema = self.slvconf.getSilverParquetSchema()

        def json_value(value):
            return (base64.b64encode(value).decode("ascii")
                    if isinstance(value, bytes) else str(value))

        for pg_batch, pg_load_id, pg_document_id  in self.extract_file_content():

            rows = [
                {
                    **page,
                    "page_content": json.dumps(page["page_content"], default=json_value)
                }
                for page in pg_batch
            ]

            df = self.spark.createDataFrame(rows, schema=parquet_schema)
            (df.write
                .format("parquet")
                .mode("append")
                .save(f"{self.parquet_write_folder}/{pg_load_id}/{pg_document_id}/")
            )

        self.close_doc()
    
    
    def close_doc(self):
        if self.doc is not None:
            self.doc.close()
            self.doc = None
    
    



