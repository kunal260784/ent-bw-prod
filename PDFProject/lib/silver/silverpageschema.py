
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    LongType, FloatType, ArrayType, BooleanType, BinaryType
)

# Bounding box: [x0, y0, x1, y1]
bbox_schema = ArrayType(FloatType())

# Text span
span_schema = StructType([
    StructField("size", FloatType(), True),
    StructField("flags", IntegerType(), True),
    StructField("font", StringType(), True),
    StructField("color", LongType(), True),
    StructField("ascender", FloatType(), True),
    StructField("descender", FloatType(), True),
    StructField("text", StringType(), True),
    StructField("origin", ArrayType(FloatType()), True),
    StructField("bbox", bbox_schema, True)
])

# Text line
line_schema = StructType([
    StructField("spans", ArrayType(span_schema), True),
    StructField("wmode", IntegerType(), True),
    StructField("dir", ArrayType(FloatType()), True),
    StructField("bbox", bbox_schema, True)
])

# Image block fields
image_block_schema = StructType([
    StructField("type", IntegerType(), True),
    StructField("number", IntegerType(), True),
    StructField("bbox", bbox_schema, True),
    StructField("width", IntegerType(), True),
    StructField("height", IntegerType(), True),
    StructField("ext", StringType(), True),
    StructField("colorspace", IntegerType(), True),
    StructField("xres", IntegerType(), True),
    StructField("yres", IntegerType(), True),
    StructField("bpc", IntegerType(), True),
    StructField("transform", ArrayType(FloatType()), True),
    StructField("size", LongType(), True),
    StructField("image", BinaryType(), True)
])

# Text block fields
text_block_schema = StructType([
    StructField("type", IntegerType(), True),
    StructField("number", IntegerType(), True),
    StructField("bbox", bbox_schema, True),
    StructField("lines", ArrayType(line_schema), True)
])

# Common block schema
block_schema = StructType([
    StructField("type", IntegerType(), True),
    StructField("number", IntegerType(), True),
    StructField("bbox", bbox_schema, True),
    StructField("lines", ArrayType(line_schema), True),
    StructField("width", IntegerType(), True),
    StructField("height", IntegerType(), True),
    StructField("ext", StringType(), True),
    StructField("colorspace", IntegerType(), True),
    StructField("xres", IntegerType(), True),
    StructField("yres", IntegerType(), True),
    StructField("bpc", IntegerType(), True),
    StructField("transform", ArrayType(FloatType()), True),
    StructField("size", LongType(), True),
    StructField("image", BinaryType(), True)
])

# Complete page dictionary
page_schema = StructType([
    StructField("width", FloatType(), True),
    StructField("height", FloatType(), True),
    StructField("blocks", ArrayType(block_schema), True)
])
