import uuid

import pytest

from pynamodb.attributes import NumberAttribute, UnicodeAttribute
from pynamodb.indexes import AllProjection, GlobalSecondaryIndex
from pynamodb.models import Model


@pytest.mark.ddblocal
@pytest.mark.parametrize('explicit', [False, True])
def test_reused_index_names_match_table_schema_and_requests(ddb_url: str, explicit: bool) -> None:
    class SharedIndex(GlobalSecondaryIndex):
        class Meta:
            projection = AllProjection()
            read_capacity_units = 1
            write_capacity_units = 1
        key = UnicodeAttribute(hash_key=True)
        timestamp = NumberAttribute(range_key=True)

    if explicit:
        SharedIndex.Meta.index_name = 'legacy-wire-name'
    models = []
    created = []
    try:
        for number, slot in enumerate(['first_lookup', 'second_lookup']):
            meta = type('Meta', (), {
                'table_name': 'index-isolation-' + uuid.uuid4().hex,
                'host': ddb_url, 'region': 'us-east-1',
            })
            model = type('Record' + str(number), (Model,), {
                'Meta': meta, 'key': UnicodeAttribute(hash_key=True),
                'record': UnicodeAttribute(range_key=True), 'timestamp': NumberAttribute(),
                'value': UnicodeAttribute(), slot: SharedIndex(),
            })
            model.create_table(read_capacity_units=1, write_capacity_units=1, wait=True)
            created.append(model)
            model('partition', 'record', timestamp=1, value=str(number)).save()
            models.append((model, slot, str(number)))
        for model, slot, expected in models:
            expected_name = 'legacy-wire-name' if explicit else slot
            table = model.describe_table()
            assert table['GlobalSecondaryIndexes'][0]['IndexName'] == expected_name
            index = getattr(model, slot)
            assert [item.value for item in index.query('partition')] == [expected]
            assert index.count('partition') == 1
            assert [item.value for item in index.scan()] == [expected]
    finally:
        for model in reversed(created):
            model.delete_table()
