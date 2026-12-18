from typing import Any, Type
from unittest.mock import patch

import pytest

from pynamodb.attributes import NumberAttribute, UnicodeAttribute
from pynamodb.indexes import AllProjection, GlobalSecondaryIndex, Index, LocalSecondaryIndex
from pynamodb.models import Model


def index_type(kind: str = 'global', explicit_name: Any = None) -> Any:
    parent = GlobalSecondaryIndex if kind == 'global' else LocalSecondaryIndex
    meta = type('Meta', (), {
        'projection': AllProjection(), 'read_capacity_units': 1, 'write_capacity_units': 1,
    })
    if explicit_name is not None:
        meta.index_name = explicit_name
    return type('SharedIndex', (parent,), {
        'Meta': meta, 'key': UnicodeAttribute(hash_key=True),
        'timestamp': NumberAttribute(range_key=True),
    })


def model_type(name: str, slot: str, template: Any) -> Type[Model]:
    return type(name, (Model,), {
        'Meta': type('Meta', (), {'table_name': name, 'region': 'us-east-1'}),
        'key': UnicodeAttribute(hash_key=True), 'record': UnicodeAttribute(range_key=True),
        'timestamp': NumberAttribute(), slot: template(),
    })


@pytest.mark.parametrize('kind', ['global', 'local'])
@pytest.mark.parametrize('reverse', [False, True])
def test_default_names_follow_each_model_attribute(kind: str, reverse: bool) -> None:
    shared = index_type(kind)
    definitions = [('First', 'first_lookup'), ('Second', 'second_lookup')]
    if reverse:
        definitions.reverse()
    models = {name: model_type(name, slot, shared) for name, slot in definitions}
    schema_key = 'global_secondary_indexes' if kind == 'global' else 'local_secondary_indexes'
    for name, slot in definitions:
        model = models[name]
        index = getattr(model, slot)
        assert index._model is model
        assert index.Meta.index_name == slot
        assert model._get_schema()[schema_key][0]['index_name'] == slot
    assert not hasattr(shared.Meta, 'index_name')


@pytest.mark.parametrize('kind', ['global', 'local'])
def test_explicit_legacy_names_are_preserved(kind: str) -> None:
    shared = index_type(kind, 'legacy-wire-name')
    first = model_type('First', 'first_lookup', shared)
    second = model_type('Second', 'second_lookup', shared)
    schema_key = 'global_secondary_indexes' if kind == 'global' else 'local_secondary_indexes'
    for model, slot in [(first, 'first_lookup'), (second, 'second_lookup')]:
        assert getattr(model, slot).Meta.index_name == 'legacy-wire-name'
        assert model._get_schema()[schema_key][0]['index_name'] == 'legacy-wire-name'
    assert shared.Meta.index_name == 'legacy-wire-name'


def test_two_instances_on_one_model_keep_both_indexes() -> None:
    shared = index_type()
    model = type('TwoIndexes', (Model,), {
        'Meta': type('Meta', (), {'table_name': 'two-index-tests'}),
        'key': UnicodeAttribute(hash_key=True), 'timestamp': NumberAttribute(),
        'first_lookup': shared(), 'second_lookup': shared(),
    })
    assert set(model._indexes) == {'first_lookup', 'second_lookup'}
    assert {index['index_name'] for index in model._get_schema()['global_secondary_indexes']} == {
        'first_lookup', 'second_lookup',
    }


@pytest.mark.parametrize('operation', ['query', 'count', 'scan'])
def test_requests_use_the_bound_instance_name(operation: str) -> None:
    shared = index_type()
    model_type('First', 'first_lookup', shared)
    second = model_type('Second', 'second_lookup', shared)
    marker = 42 if operation == 'count' else object()
    args = ('partition',) if operation != 'scan' else ()
    with patch.object(second, operation, return_value=marker) as request:
        assert getattr(second.second_lookup, operation)(*args) is marker
    assert request.call_args[1]['index_name'] == 'second_lookup'


def test_inherited_index_retains_name_and_binds_to_child() -> None:
    template = index_type()
    parent = model_type('Parent', 'by_timestamp', template)
    child = type('Child', (parent,), {
        'Meta': type('Meta', (), {'table_name': 'child-index-tests'}),
    })
    assert parent.by_timestamp._model is parent
    assert child.by_timestamp._model is child
    assert parent.by_timestamp.Meta.index_name == 'by_timestamp'
    assert child.by_timestamp.Meta.index_name == 'by_timestamp'
    assert child._get_schema()['global_secondary_indexes'][0]['index_name'] == 'by_timestamp'


@pytest.mark.parametrize('meta', [None, type('Meta', (), {})])
def test_existing_configuration_errors(meta: Any) -> None:
    invalid = type('InvalidIndex', (Index,), {'Meta': meta})
    with pytest.raises(ValueError):
        invalid()
