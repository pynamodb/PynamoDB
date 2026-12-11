import uuid

import pytest

from pynamodb.attributes import JSONAttribute, UnicodeAttribute
from pynamodb.models import Model


@pytest.mark.ddblocal
@pytest.mark.parametrize('has_range', [False, True])
def test_json_keys_single_and_batch_get(ddb_url: str, has_range: bool) -> None:
    class Meta:
        table_name = 'json-batch-' + uuid.uuid4().hex
        host = ddb_url
        region = 'us-east-1'

    attributes = {
        'Meta': Meta,
        'key': JSONAttribute(hash_key=True),
        'value': UnicodeAttribute(),
    }
    if has_range:
        attributes['sort_key'] = JSONAttribute(range_key=True)
    model = type('JsonBatchModel', (Model,), attributes)
    model.create_table(wait=True, billing_mode='PAY_PER_REQUEST')
    try:
        inputs = []
        for index in range(3):
            key = {'tenant': index}
            sort_key = {'record': index}
            values = {'key': key, 'value': str(index)}
            if has_range:
                values['sort_key'] = sort_key
            model(**values).save()
            inputs.append((key, sort_key) if has_range else key)
        first = model.get({'tenant': 0}, {'record': 0}) if has_range else model.get({'tenant': 0})
        assert first.value == '0'
        results = list(model.batch_get(inputs + inputs, consistent_read=True))
        assert len(results) == 3
        assert {item.value for item in results} == {'0', '1', '2'}
    finally:
        model.delete_table()
