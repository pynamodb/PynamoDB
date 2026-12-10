"""Model-specific index metadata must survive connection inheritance."""
from copy import deepcopy
from typing import Tuple, Type
from unittest.mock import patch

import pytest

from pynamodb.attributes import DiscriminatorAttribute, UnicodeAttribute
from pynamodb.connection.base import Connection
from pynamodb.indexes import AllProjection, GlobalSecondaryIndex, LocalSecondaryIndex
from pynamodb.models import Model


def model_pair(warm_before_definition: bool, polymorphic: bool, index_kind: str = 'global') -> Tuple[Type[Model], Type[Model]]:
    class LookupIndex(GlobalSecondaryIndex if index_kind == 'global' else LocalSecondaryIndex):
        class Meta:
            index_name = 'lookup-index'
            projection = AllProjection()

        lookup = UnicodeAttribute(hash_key=index_kind == 'global', range_key=index_kind == 'local')
        if index_kind == 'local':
            id = UnicodeAttribute(hash_key=True)

    class ParentMeta:
        table_name = 'inherited-index-fixture'
        region = 'us-east-1'
        host = 'http://127.0.0.1:9'
        aws_access_key_id = 'dummy'
        aws_secret_access_key = 'dummy'

    namespace = {'Meta': ParentMeta, 'id': UnicodeAttribute(hash_key=True),
                 'sort': UnicodeAttribute(range_key=True)}
    if polymorphic:
        namespace['kind'] = DiscriminatorAttribute()
    parent = type('Parent', (Model,), namespace)
    if warm_before_definition:
        parent._get_connection()
    child = type(
        'Child', (parent,),
        {'lookup': UnicodeAttribute(null=True), 'by_lookup': LookupIndex()},
        **({'discriminator': 'child'} if polymorphic else {})
    )
    if not warm_before_definition:
        parent._get_connection()
    return parent, child


@pytest.mark.parametrize('index_kind', ['global', 'local'])
@pytest.mark.parametrize('warm_before_definition', [False, True])
@pytest.mark.parametrize('polymorphic', [False, True])
def test_subclass_index_query_with_inherited_connection(warm_before_definition: bool, polymorphic: bool, index_kind: str) -> None:
    parent, child = model_pair(warm_before_definition, polymorphic, index_kind)
    parent_connection = parent._get_connection()
    parent_metadata = deepcopy(parent_connection.get_meta_table().data)
    with patch.object(Connection, 'dispatch', autospec=True, return_value={'Items': [], 'Count': 0, 'ScannedCount': 0}) as dispatch:
        assert list(child.by_lookup.query('value')) == []
        assert dispatch.call_args[0][1] == 'Query'
        assert dispatch.call_args[0][2]['IndexName'] == 'lookup-index'
        assert {'S': 'value'} in dispatch.call_args[0][2]['ExpressionAttributeValues'].values()
        assert list(child.by_lookup.query('another')) == []
        assert dispatch.call_count == 2
    child_connection = child._get_connection()
    assert child_connection is child._get_connection()
    assert child_connection.get_meta_table().has_index_name('lookup-index')
    # The parent's cached schema and connection are not changed by a child query.
    assert parent._get_connection() is parent_connection
    assert parent_connection.get_meta_table().data == parent_metadata
    if not polymorphic or warm_before_definition:
        assert child_connection is not parent_connection
    else:
        assert child_connection is parent_connection


def test_subclass_without_new_indexes_keeps_shared_connection() -> None:
    parent, child = model_pair(False, True)
    class Grandchild(child, discriminator='grandchild'):
        pass
    assert Grandchild._get_connection() is child._get_connection()
    assert parent._get_connection() is child._get_connection()


def test_inherited_connection_still_rejects_unknown_index() -> None:
    _, child = model_pair(True, True)
    connection = child._get_connection().connection
    with patch.object(Connection, 'dispatch', autospec=True) as dispatch:
        with pytest.raises(ValueError, match='has no index: unknown-index'):
            connection.query('inherited-index-fixture', 'value', index_name='unknown-index')
        dispatch.assert_not_called()
