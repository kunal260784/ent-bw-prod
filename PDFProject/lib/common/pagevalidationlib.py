
class PageValidationPyMuPDF:
    """Utility helpers for validating page-level content quality of PyMuPDF output."""

    @staticmethod
    def text_length(text: str) -> int:
        """Return the number of characters in the given page text.

        Args:
            text: Raw text extracted from a page.

        Returns:
            int: Total character count of ``text``.
        """
        return len(text)

    @staticmethod
    def word_count(text: str) -> int:
        """Return the number of whitespace-separated words in the given page text.

        Args:
            text: Raw text extracted from a page.

        Returns:
            int: Total word count of ``text``.
        """
        return len(text.split())

    @staticmethod
    def invalid_char_count(text: str) -> int:
        """Count invalid characters in the given page text.

        A character is considered invalid if it is the Unicode replacement
        character (U+FFFD) or a control character below code point 32 that is
        not one of the allowed whitespace characters (tab, newline, carriage
        return, form feed).

        Args:
            text: Raw text extracted from a page.

        Returns:
            int: Number of invalid characters found in ``text``.
        """
        return sum(
            1 for char in text
            if char == "\ufffd"
            or (
                ord(char) < 32
                and char not in "\t\n\r\f"
            )
        )

    @staticmethod
    def invalid_char_ratio(text: str) -> float:
        """Return the ratio of invalid characters to total characters.

        Args:
            text: Raw text extracted from a page.

        Returns:
            float: Ratio of invalid characters to total characters in
            ``text``; ``0.0`` if ``text`` is empty.
        """
        total_chars = PageValidationPyMuPDF.text_length(text)

        if total_chars == 0:
            return 0.0

        return (
            PageValidationPyMuPDF.invalid_char_count(text)
            / total_chars
        )

    @staticmethod
    def get_content_count(pg_dict: dict) -> dict:
        """Count text blocks, images, and drawings on a page.

        Classifies each block in a PyMuPDF page dictionary by its ``type``
        field: 0 for text blocks, 1 for images, and 3 for drawings.

        Args:
            pg_dict: PyMuPDF page dictionary (from ``page.get_text("dict")``)
                containing a ``"blocks"`` list.

        Returns:
            dict: A dictionary with keys ``"text_block_count"``,
            ``"image_count"``, and ``"drawing_count"`` mapping to their
            respective integer counts.
        """
        text_block_count = 0
        image_count = 0
        drawing_count = 0

        for blk in pg_dict.get("blocks", []):

            if blk is None:
                continue

            if blk.get("type") == 0:
                text_block_count += 1
            elif blk.get("type") == 1:
                image_count += 1
            elif blk.get("type") == 3:
                drawing_count += 1

        return {
            "text_block_count": text_block_count,
            "image_count": image_count,
            "drawing_count": drawing_count,
        }

    @staticmethod
    def get_table_count(pg) -> int:
        """Return the number of tables pymupdf detects on a page.

        Uses pymupdf's heuristic table detector
        (``page.find_tables()``). Unlike the block-type counts, this is a
        detection result rather than a structural count, so it can be
        slower and may miss or over-detect on unusual layouts.

        Args:
            pg: A PyMuPDF page object.

        Returns:
            int: Number of tables detected on the page.
        """
        return len(pg.find_tables().tables)

    # @staticmethod
    # def get_content_count(pg_dict: dict) -> dict:
    #     """Count text blocks, images, and drawings on a page.

    #     Classifies each block in a PyMuPDF page dictionary by its ``type``
    #     field: 0 for text blocks, 1 for images, and 3 for drawings.

    #     Args:
    #         pg_dict: PyMuPDF page dictionary (from ``page.get_text("dict")``)
    #             containing a ``"blocks"`` list.

    #     Returns:
    #         dict: A dictionary with keys ``"text_block_count"``,
    #         ``"image_count"``, and ``"drawing_count"`` mapping to their
    #         respective integer counts.
    #     """
    #     text_block_count = 0
    #     image_count = 0
    #     drawing_count = 0

    #     for blk in pg_dict.get("blocks",[]):

    #         if blk is None:
    #             continue

    #         if blk.get("type") == 0:
    #             text_block_count += 1
    #         elif blk.get("type") == 1:
    #             image_count += 1
    #         elif blk.get("type") == 3:
    #             drawing_count += 1

    #     return {
    #             "text_block_count": text_block_count, 
    #             "image_count": image_count,
    #             "drawing_count": drawing_count
    #             }
    
    # @staticmethod
    # def validate_page_extraction(pg_dict: dict) -> bool:
    #     """Check whether a PyMuPDF page dictionary is structurally valid.

    #     Validates that the extracted page dictionary is a dict and that its
    #     ``"blocks"`` entry is a list, i.e. the page extraction produced the
    #     expected structure.

    #     Args:
    #         pg_dict: PyMuPDF page dictionary (from ``page.get_text("dict")``)
    #             to validate.

    #     Returns:
    #         bool: ``True`` if ``pg_dict`` is a dict with a ``"blocks"`` list;
    #         ``False`` otherwise.
    #     """
    #     return (
    #         isinstance(pg_dict, dict)
    #         and isinstance(pg_dict.get("blocks"), list)
    #     )



