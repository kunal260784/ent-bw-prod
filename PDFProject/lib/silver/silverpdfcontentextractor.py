from pyspark.sql.functions import col
import importlib
import os, sys
import pyspark.sql.functions as F
from pyspark.sql import DataFrame

# Required only when running this file directly; a no-op when imported as
# part of the PDFProject package. Remove once the package is installed.
project_root = os.path.abspath("../../")
if project_root not in sys.path:
    sys.path.append(project_root)




import lib.silver.silverpageschema
importlib.reload(lib.silver.silverpageschema)

import lib.silver.silverpageschema as sc


class SilverPDFContentExtractor:

    @staticmethod
    def flatten_struct(df, struct_col, prefix, exclude=()):
            """Alias every field of `struct_col` as {prefix}{field}.

            Field names come from the parsed schema (silverpageschema.page_schema),
            so the schema stays the single source of truth: a new pymupdf field
            flows through here without editing this module.
            """
            fields = df.schema[struct_col].dataType.fields
            exprs = [F.col(f"{struct_col}.{f.name}").alias(f"{prefix}{f.name}")
                    for f in fields if f.name not in exclude]
            return df.select("*", *exprs)

    @staticmethod
    def buildPYMUPDFSpanDataFrame(staged_df):
            """LEVELS 1-3 — parse the page JSON ONCE and flatten blocks -> lines ->
            spans in a single posexplode chain. Every row is a span carrying its
            block_* and line_* detail, so block-level and span-level detail live
            in ONE dataframe; line_pos / span_pos keep the reading order, captured
            the moment each array is opened. Blocks without lines/spans (images,
            drawings) survive as null-span rows, mirroring explode_outer.
            flatten_struct is applied via .transform() extra args (Spark 3.3+) —
            no lambdas needed.
            """
            return (staged_df
            .select("document_id", "load_id", "filename", "page_number",
                    F.from_json(F.col("page_content"), sc.page_schema).alias("pg"))
            .select("*", F.explode_outer(F.col("pg.blocks")).alias("blk"))
            .drop("pg")
            .transform(SilverPDFContentExtractor.flatten_struct, "blk", "block_")
            .drop("blk")
            .select("*", F.posexplode_outer(F.col("block_lines")).alias("line_pos", "line"))
            .drop("block_lines")
            .transform(SilverPDFContentExtractor.flatten_struct, "line", "line_")
            .drop("line")
            .select("*", F.posexplode_outer(F.col("line_spans")).alias("span_pos", "span"))
            .drop("line_spans")
            .transform(SilverPDFContentExtractor.flatten_struct, "span", "span_")
            .drop("span"))

    @staticmethod
    def buildImageDataFrame(element_df):
            """VIEW — images are a filter of the element dataframe: an image block
            has no lines/spans, so it appears as one null-span row whose block_*
            fields carry the full image detail (binaries exist only there)."""
            return (element_df.filter(F.col("block_type") == 1)
            .select("document_id", "page_number", "load_id", "block_number",
                    F.col("block_bbox").alias("image_bbox"),
                    F.col("block_width").alias("image_width"),
                    F.col("block_height").alias("image_height"),
                    F.col("block_ext").alias("image_ext"),
                    F.col("block_colorspace").alias("image_colorspace"),
                    F.col("block_xres").alias("image_xres"),
                    F.col("block_yres").alias("image_yres"),
                    F.col("block_bpc").alias("image_bpc"),
                    F.col("block_transform").alias("image_transform"),
                    F.col("block_size").alias("image_size"),
                    F.col("block_image").alias("image_bytes")))

    @staticmethod     
    def getDataframebyParser(df: DataFrame, parser_type: list) -> dict:
        """LEVEL 0 — get the document-level metadata from the sourcefileid."""
        result = {}
        for parser in parser_type:
                result[parser] = df.filter(col('fallback') == parser)

        return result

        
                
            
