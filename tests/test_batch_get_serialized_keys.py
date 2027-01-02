import copy
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Type
from unittest.mock import patch

import pytest

from pynamodb.attributes import BinaryAttribute, JSONAttribute, NumberAttribute, UnicodeAttribute
from pynamodb.models import Model
from pynamodb.exceptions import GetError


class JsonKeys(Model):
    class Meta:
        table_name = 'json-key-tests'
    key = JSONAttribute(hash_key=True)


class JsonRangeKeys(JsonKeys):
    sort_key = JSONAttribute(range_key=True)


class StringKeys(Model):
    class Meta:
        table_name = 'string-key-tests'
    key = UnicodeAttribute(hash_key=True)


class LowercaseAttribute(UnicodeAttribute):
    def serialize(self, value: str) -> str:
        return value.lower()


class LowercaseKeys(StringKeys):
    key = LowercaseAttribute(hash_key=True)


class NumericKeys(StringKeys):
    key = NumberAttribute(hash_key=True)


class BinaryKeys(StringKeys):
    key = BinaryAttribute(hash_key=True, legacy_encoding=False)


def collect_requests(model: Type[Model], inputs: Iterable[Any]) -> List[List[Dict[str, Any]]]:
    requests = []

    def page(keys: List[Dict[str, Any]], **kwargs: Any) -> Any:
        requests.append(copy.deepcopy(keys))
        return [], []

    with patch.object(model, '_batch_get_page', side_effect=page):
        assert list(model.batch_get(inputs)) == []
    return requests


@pytest.mark.parametrize('key', [{'id': 1}, ['tenant', 1]])
def test_json_hash_keys(key: Any) -> None:
    requests = collect_requests(JsonKeys, [key, copy.deepcopy(key)])
    assert requests == [[{'key': JsonKeys.key.serialize(key)}]]


def test_json_composite_keys() -> None:
    key = ({'tenant': 1}, {'record': 2})
    requests = collect_requests(JsonRangeKeys, [key, copy.deepcopy(key)])
    assert requests == [[{'key': '{"tenant": 1}', 'sort_key': '{"record": 2}'}]]


def test_deduplicate_serialization_collisions() -> None:
    assert collect_requests(LowercaseKeys, ['A', 'a']) == [[{'key': 'a'}]]


def test_preserve_distinct_serialized_json_strings() -> None:
    first = {'a': 1, 'b': 2}
    second = {'b': 2, 'a': 1}
    requests = collect_requests(JsonKeys, [first, second])
    assert len(requests) == 1
    assert {item['key'] for item in requests[0]} == {
        JsonKeys.key.serialize(first), JsonKeys.key.serialize(second),
    }
    assert len(requests[0]) == 2


def test_binary_keys() -> None:
    assert collect_requests(BinaryKeys, [b'key', bytearray(b'key')]) == [[{'key': b'key'}]]


def test_numeric_identity_is_lossless() -> None:
    values = [1, 1.0, 0, -0.0, 10**37 + 1, 10**37 + 2]
    requests = collect_requests(NumericKeys, values)
    assert len(requests) == 1
    assert len(requests[0]) == 4
    assert {Decimal(item['key']) for item in requests[0]} == {
        Decimal(1), Decimal(0), Decimal(10**37 + 1), Decimal(10**37 + 2),
    }


def test_deduplicate_across_batch_boundaries() -> None:
    keys = [{'id': index} for index in range(101)]
    inputs = (key for key in keys + [keys[0], keys[-1]])
    requests = collect_requests(JsonKeys, inputs)
    assert [len(page) for page in requests] == [100, 1]
    assert {item['key'] for page in requests for item in page} == {
        JsonKeys.key.serialize(key) for key in keys
    }


def test_unprocessed_keys_are_retried() -> None:
    requests = []
    first = {'id': 1}
    second = {'id': 2}

    def page(keys: List[Dict[str, Any]], **kwargs: Any) -> Any:
        requests.append(copy.deepcopy(keys))
        assert kwargs == {'consistent_read': True, 'attributes_to_get': ['key']}
        if len(requests) == 1:
            assert len(keys) == 2
            return [], [keys[0]]
        assert keys == [requests[0][0]]
        return [{'key': {'S': keys[0]['key']}}], []

    with patch.object(JsonKeys, '_batch_get_page', side_effect=page):
        result = list(JsonKeys.batch_get([first, second, first],
                                        consistent_read=True, attributes_to_get=['key']))
    assert len(requests) == 2
    assert len(result) == 1
    assert result[0].key in [first, second]


def test_existing_string_deduplication() -> None:
    assert collect_requests(StringKeys, ['same', 'same']) == [[{'key': 'same'}]]


def test_empty_input() -> None:
    assert collect_requests(JsonKeys, []) == []


@pytest.mark.parametrize('key', ['ab', ('a', 'b', 'c')])
def test_invalid_composite_key_shape(key: Any) -> None:
    with pytest.raises(ValueError, match='exactly 2 elements'):
        collect_requests(JsonRangeKeys, [key])


def test_serialization_error_propagates() -> None:
    with pytest.raises(AttributeError):
        collect_requests(LowercaseKeys, [1])


def test_malformed_numeric_key_uses_existing_request_validation() -> None:
    def reject(keys: List[Dict[str, Any]], **kwargs: Any) -> Any:
        assert keys == [{'key': NumericKeys.key.serialize('invalid')}]
        raise GetError('invalid numeric key')

    with patch.object(NumericKeys, '_batch_get_page', side_effect=reject):
        with pytest.raises(GetError, match='invalid numeric key'):
            list(NumericKeys.batch_get(['invalid']))
