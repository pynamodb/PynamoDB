import uuid

import pytest

from pynamodb.attributes import UnicodeAttribute
from pynamodb.models import Model


@pytest.mark.ddblocal
def test_batch_get_missing_items_and_existing_items(ddb_url: str) -> None:
    class Record(Model):
        class Meta:
            table_name = 'empty-batch-control-' + uuid.uuid4().hex
            host = ddb_url
            region = 'us-east-1'
        key = UnicodeAttribute(hash_key=True)
        value = UnicodeAttribute()

    Record.create_table(read_capacity_units=1, write_capacity_units=1, wait=True)
    try:
        assert list(Record.batch_get(['missing'], consistent_read=True)) == []
        Record('present', value='kept').save()
        items = list(Record.batch_get(['missing', 'present'], consistent_read=True))
        assert [(item.key, item.value) for item in items] == [('present', 'kept')]
    finally:
        Record.delete_table()
