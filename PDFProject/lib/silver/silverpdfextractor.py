
"""Spark-free PDF page extractor for ONE PDF.

Executor-safe: holds only serializable state and writes parquet directly
with pandas, so it can be constructed inside a mapInPandas worker with no
SparkSession. Writes to {parquet_write_folder}/{load_id}/{document_id}/
with one part-XXXXX.parquet file per batch of pages.
"""
import base64
import json
import os
import shutil

import pandas as pd
import pymupdf

from lib.common.pagevalidationlib import PageValidationPyMuPDF


def _json_value(value):
    """Serialize bytes as base64, everything else as str."""
    return (base64.b64encode(value).decode("ascii")
            if isinstance(value, bytes) else str(value))


def _normalize_path(path):
    """Normalize dbfs:/... to the /dbfs/... mount (classic clusters);
    on serverless, /Volumes and workspace paths are already valid local
    filesystem paths."""
    if path.startswith("dbfs:"):
        path = "/dbfs" + path[len("dbfs:"):]
    return path.rstrip("/")


class SilverPDFDocExtractor:
    """Executor-safe, Spark-free extractor for ONE PDF.

    Constructed per PDF inside a mapInPandas worker. `file` is a row-like
    object (pandas Series or Spark Row) with fields: path, sourcefileid,
    loadid, filename. Holds only serializable state; writes parquet
    directly with pandas, so it never needs a SparkSession.
    """

    def __init__(self, file, extract_mode: str = "dict", batch_size: int = 10,
                 parquet_write_folder: str = "", file_mode: str = "overwrite"):
        self.file = file
        self.extract_mode = extract_mode
        # control-table configs arrive as strings (e.g. "5"); the batch loop
        # does arithmetic with this value, so cast it once here
        self.batch_size = int(batch_size)
        self.parquet_write_folder = parquet_write_folder
        self.file_mode = file_mode
        self.load_id = file["loadid"]
        self.document_id = file["sourcefileid"]
        self.folder = _normalize_path(
            f"{self.parquet_write_folder}/{self.load_id}/{self.document_id}/")
        self.doc = None

    def getCleanFile(self, path):
        return str(path).replace("dbfs:", "")

    def open_file(self):
        return pymupdf.open(filename=self.getCleanFile(self.file["path"]),
                            filetype="pdf")

    def extract_file_content(self):
        """Yield lists of page dicts, batch_size pages at a time.

        Each page carries both representations: `page_content` (the raw
        JSON of pg.get_text(extract_mode)) for the element/explode path,
        and `page_text` (pg.get_text("text") — pymupdf's own consolidated
        reading-order text) plus the page-quality metrics and per-page
        object counts defined in lib.common.pagevalidationlib, so
        page-level text, quality numbers, and block/table/image/drawing
        counts are available straight from the parquet with no Spark pass.
        Block-type counts come from the same dict blocks we already parse
        (pg.get_images() would miss inline images); the table count uses
        pymupdf's find_tables() detector.
        """
        pages = []
        for pg_no, pg in enumerate(self.doc, start=1):
            page_text = pg.get_text("text")
            pg_dict = pg.get_text(self.extract_mode)
            # counts need the dict mode's block list; guard so a different
            # extract_mode degrades to zeros instead of failing the load
            counts = (PageValidationPyMuPDF.get_content_count(pg_dict)
                      if isinstance(pg_dict, dict)
                      else {"text_block_count": 0, "image_count": 0,
                            "drawing_count": 0})
            page = {
                "document_id": self.document_id,
                "load_id": self.load_id,
                "filename": self.file["filename"],
                "path": _normalize_path(self.file["path"]),
                "page_number": pg_no,
                "page_content": json.dumps(pg_dict, default=_json_value),
                "page_text": page_text,
                "text_length": PageValidationPyMuPDF.text_length(page_text),
                "word_count": PageValidationPyMuPDF.word_count(page_text),
                "invalid_char_count": PageValidationPyMuPDF.invalid_char_count(page_text),
                "invalid_char_ratio": PageValidationPyMuPDF.invalid_char_ratio(page_text),
                "text_block_count": counts["text_block_count"],
                "image_count": counts["image_count"],
                "drawing_count": counts["drawing_count"],
                "table_count": PageValidationPyMuPDF.get_table_count(pg),
            }
            pages.append(page)
            if pg_no % self.batch_size == 0:
                yield pages
                pages = []
        if pages:
            yield pages

    def process_batches(self):
        """Extract all pages and write them as parquet directly (pandas).

        file_mode 'overwrite' clears the document folder first; 'append'
        keeps existing files. Returns the number of pages written.

        Raises on any open/extract/write failure — a failed page read inside
        extract_file_content propagates up through the generator. Partial
        part-*.parquet files from batches already written are left in place;
        with file_mode 'overwrite' the next attempt clears this document's
        folder before writing. The mapInPandas caller converts the raise
        into a FAILED status row with the error message.
        """
        try:
            if self.file_mode == "overwrite" and os.path.exists(self.folder):
                shutil.rmtree(self.folder)
            os.makedirs(self.folder, exist_ok=True)

            self.doc = self.open_file()
            pages_written = 0
            for batch_no, pg_batch in enumerate(self.extract_file_content(),
                                                start=1):
                (pd.DataFrame(pg_batch)
                    .to_parquet(f"{self.folder}/part-{batch_no:05d}.parquet",
                                index=False))
                pages_written += len(pg_batch)
            return pages_written
        finally:
            self.close_doc()

    def close_doc(self):
        if self.doc is not None:
            self.doc.close()
            self.doc = None
