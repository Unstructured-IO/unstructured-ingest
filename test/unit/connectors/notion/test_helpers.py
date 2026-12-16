import logging
from itertools import count
from unittest.mock import MagicMock
from uuid import UUID

import pytest
from bs4 import BeautifulSoup

from unstructured_ingest.processes.connectors.notion.helpers import extract_page_html
from unstructured_ingest.processes.connectors.notion.types.block import Block


def bullet(text, *children):
    return "bulleted_list_item", text, children


def number(text, *children):
    return "numbered_list_item", text, children


def paragraph(text, *children):
    return "paragraph", text, children


PLAIN = {
    "bold": False,
    "code": False,
    "italic": False,
    "strikethrough": False,
    "underline": False,
    "color": "default",
}
SUB_PAGE = ("child_page", "Sub-page", ())
SUB_DATABASE = ("child_database", "Sub-database", ())


def render(*page) -> list:
    """Extract a page made of the given blocks. Returns its content in document order: a string
    for each paragraph and a (tag, items) tuple for each list."""
    children_by_id = {}
    ids = count(1)

    def make_block(block_type, text, children) -> Block:
        block_id = str(UUID(int=next(ids)))
        children_by_id[block_id] = [make_block(*child) for child in children]
        if block_type.startswith("child_"):
            content = {"title": text}
        else:
            rich_text = {
                "type": "text",
                "plain_text": text,
                "text": {"content": text, "link": None},
                "annotations": dict(PLAIN),
            }
            content = {"color": "default", "rich_text": [rich_text]}
        return Block.from_dict(
            {
                "id": block_id,
                "type": block_type,
                "created_time": "2026-01-01T00:00:00.000Z",
                "last_edited_time": "2026-01-01T00:00:00.000Z",
                "created_by": {"object": "user", "id": "user"},
                "last_edited_by": {"object": "user", "id": "user"},
                "archived": False,
                "in_trash": False,
                "has_children": bool(children),
                "parent": {"type": "workspace", "workspace": True},
                block_type: content,
            }
        )

    page_block = make_block("child_page", "Page", page)
    client = MagicMock()
    client.blocks.retrieve.return_value = page_block
    client.blocks.children.iterate_list.side_effect = lambda block_id: [children_by_id[block_id]]

    html = extract_page_html(client, page_block.id, logging.getLogger(__name__)).html
    content = []
    current_list = None
    for text in BeautifulSoup(html.render(), "html.parser").body.find_all(string=str.strip):
        parent_list = text.find_parent(["ul", "ol"])
        if parent_list is None:
            content.append(text.strip())
        elif parent_list is current_list:
            content[-1][1].append(text.strip())
        else:
            content.append((parent_list.name, [text.strip()]))
        current_list = parent_list
    assert content.pop(0) == "Page"
    return content


@pytest.mark.parametrize("sub_block", [SUB_PAGE, SUB_DATABASE])
@pytest.mark.parametrize(("item", "tag"), [(bullet, "ul"), (number, "ol")])
def test_list_before_trailing_sub_page_or_database_is_kept(item, tag, sub_block):
    assert render(paragraph("intro"), item("a"), item("b"), sub_block) == [
        "intro",
        (tag, ["a", "b"]),
    ]


def test_list_followed_by_the_other_list_type_is_kept():
    assert render(bullet("a"), bullet("b"), number("1"), number("2"), bullet("c")) == [
        ("ul", ["a", "b"]),
        ("ol", ["1", "2"]),
        ("ul", ["c"]),
    ]


def test_nested_lists_are_kept_in_document_order():
    assert render(
        bullet("a", bullet("x"), number("1"), SUB_PAGE),
        bullet("b", number("2")),
        number("3"),
        SUB_DATABASE,
    ) == [
        ("ul", ["a"]),
        ("ul", ["x"]),
        ("ol", ["1"]),
        ("ul", ["b"]),
        ("ol", ["2"]),
        ("ol", ["3"]),
    ]


@pytest.mark.parametrize("sub_blocks", [(), (SUB_PAGE,)])
def test_list_is_not_split_or_repeated(sub_blocks):
    """Covers a list at the end of the page, and one with a sub-page between its items."""
    assert render(paragraph("intro"), bullet("a"), *sub_blocks, bullet("b")) == [
        "intro",
        ("ul", ["a", "b"]),
    ]
