"""
Tests for adaptive cards message format.

The expected results are saved as JSON files in the resources/ directory.
These files can be viewed and tested using:
1. VS Code's Adaptive Cards extension
2. Adaptive Cards Designer (https://adaptivecards.io/designer/) - useful for checking how cards
   look across different products, devices, themes and schema versions
"""

import uuid
from pathlib import Path

import pytest

from elementary.messages.blocks import (
    ExpandableBlock,
    FactBlock,
    FactListBlock,
    HeaderBlock,
    LineBlock,
    LinesBlock,
    MentionBlock,
    TextBlock,
)
from elementary.messages.formats.adaptive_cards import format_adaptive_card
from elementary.messages.message_body import MessageBody
from tests.unit.messages.formats.base_test_format import BaseTestFormat
from tests.unit.messages.utils import assert_expected_json, get_expected_file_path

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"


@pytest.fixture(autouse=True)
def mock_uuid(monkeypatch):
    class MockUUID:
        def __init__(self):
            self.counter = 0

        def __call__(self):
            self.counter += 1
            return uuid.UUID(
                f"00000000-0000-0000-0000-{self.counter:012d}"  # noqa: E231
            )

    mock = MockUUID()
    monkeypatch.setattr(uuid, "uuid4", mock)
    return mock


class TestAdaptiveCards(BaseTestFormat[dict]):
    def format(self, message_body: MessageBody) -> dict:
        return format_adaptive_card(message_body)

    def get_expected_file_path(self, name: str) -> Path:
        return get_expected_file_path(FIXTURES_DIR, f"{name}.json")

    def assert_expected_value(self, result: dict, expected_file_path: Path) -> None:
        assert_expected_json(result, expected_file_path)

    @pytest.mark.parametrize(
        "version,should_raise",
        [
            pytest.param("1.6", False, id="supported_version"),
            pytest.param("1.1", True, id="unsupported_version_low"),
            pytest.param("1.7", True, id="unsupported_version_high"),
        ],
    )
    def test_format_version_validation(self, version, should_raise):
        message_body = MessageBody(blocks=[HeaderBlock(text="Test")])

        if should_raise:
            try:
                format_adaptive_card(message_body, version=version)
                assert False, f"Expected ValueError for version {version}"
            except ValueError:
                pass
        else:
            result = format_adaptive_card(message_body, version=version)
            assert result["version"] == version
            assert result["type"] == "AdaptiveCard"


def _lines(*users: str) -> LinesBlock:
    return LinesBlock(
        lines=[LineBlock(inlines=[MentionBlock(user=user) for user in users], sep=", ")]
    )


def _mention_entity(email: str) -> dict:
    return {
        "type": "mention",
        "text": f"<at>{email}</at>",
        "mentioned": {"id": email, "name": email},
    }


def test_email_is_mentioned():
    card = format_adaptive_card(MessageBody(blocks=[_lines("ada@example.com")]))

    assert card["body"][0]["items"][0]["text"] == "<at>ada@example.com</at>"
    assert card["msteams"] == {
        "width": "Full",
        "entities": [_mention_entity("ada@example.com")],
    }


@pytest.mark.parametrize(
    "user",
    ["ada", "@ada", "data team", "ada@localhost", "Ada <ada@example.com>", "a@b@c.com"],
)
def test_other_than_email_stays_plain_text(user: str):
    card = format_adaptive_card(MessageBody(blocks=[_lines(user)]))

    assert card["body"][0]["items"][0]["text"] == user
    assert card["msteams"] == {"width": "Full"}


def test_mentions_are_collected_from_every_block_once():
    message = MessageBody(
        blocks=[
            FactListBlock(
                facts=[
                    FactBlock(
                        title=LineBlock(inlines=[TextBlock(text="Owners")]),
                        value=LineBlock(
                            inlines=[
                                MentionBlock(user="ada@example.com"),
                                MentionBlock(user="grace"),
                            ],
                            sep=", ",
                        ),
                    )
                ]
            ),
            LinesBlock(
                lines=[
                    LineBlock(
                        inlines=[
                            TextBlock(text="Subscribers:"),
                            LineBlock(inlines=[MentionBlock(user="alan@example.com")]),
                        ]
                    )
                ]
            ),
            ExpandableBlock(
                title="More", body=[_lines("ada@example.com", "joan@ex.com")]
            ),
        ]
    )
    card = format_adaptive_card(message)

    facts = card["body"][0]["items"][0]["facts"]
    assert facts == [{"title": "Owners", "value": "<at>ada@example.com</at>, grace"}]
    assert card["msteams"]["entities"] == [
        _mention_entity("ada@example.com"),
        _mention_entity("alan@example.com"),
        _mention_entity("joan@ex.com"),
    ]


def test_mention_markup_in_text_does_not_mention():
    text = "<at>ada@example.com</at>"
    message = MessageBody(
        blocks=[LinesBlock(lines=[LineBlock(inlines=[TextBlock(text=text)])])]
    )
    assert "entities" not in format_adaptive_card(message)["msteams"]
