import math

import pytest
from botocore.exceptions import ParamValidationError
from botocore.stub import ANY, Stubber

from pynamodb.attributes import UnicodeAttribute
from pynamodb.exceptions import GetError
from pynamodb.models import Model


@pytest.fixture
def record_model():
    class Record(Model):
        class Meta:
            table_name = 'empty-batch-responses'
            region = 'us-east-1'
            host = 'http://127.0.0.1:9'
            aws_access_key_id = 'testing'
            aws_secret_access_key = 'testing'
        key = UnicodeAttribute(hash_key=True)
        value = UnicodeAttribute(null=True)
    return Record


@pytest.mark.parametrize('size', [1, 100, 101])
@pytest.mark.parametrize('omitted', [False, True])
def test_empty_batch_pages(record_model, size, omitted):
    table = record_model.Meta.table_name
    responses = {} if omitted else {table: []}
    client = record_model._get_connection().connection.client
    with Stubber(client) as stubber:
        for _ in range(int(math.ceil(size / 100.0))):
            stubber.add_response('batch_get_item', {
                'Responses': responses, 'UnprocessedKeys': {},
            })
        assert list(record_model.batch_get([str(i) for i in range(size)])) == []
        stubber.assert_no_pending_responses()


@pytest.mark.parametrize('omitted', [False, True])
def test_empty_page_retries_only_unprocessed_keys(record_model, omitted):
    table = record_model.Meta.table_name
    key = {'key': {'S': 'pending'}}
    request = {'RequestItems': {table: {'Keys': [key], 'ConsistentRead': True}},
               'ReturnConsumedCapacity': 'TOTAL'}
    client = record_model._get_connection().connection.client
    with Stubber(client) as stubber:
        stubber.add_response('batch_get_item', {
            'Responses': {} if omitted else {table: []},
            'UnprocessedKeys': {table: {'Keys': [key]}},
        }, {'RequestItems': {table: {'Keys': ANY, 'ConsistentRead': True}},
            'ReturnConsumedCapacity': 'TOTAL'})
        stubber.add_response('batch_get_item', {
            'Responses': {table: [{'key': {'S': 'pending'}, 'value': {'S': 'found'}}]},
            'UnprocessedKeys': {},
        }, request)
        items = list(record_model.batch_get(['missing', 'pending'], consistent_read=True))
        assert [(item.key, item.value) for item in items] == [('pending', 'found')]
        stubber.assert_no_pending_responses()


def test_nonempty_page_deserializes_items(record_model):
    client = record_model._get_connection().connection.client
    with Stubber(client) as stubber:
        stubber.add_response('batch_get_item', {
            'Responses': {record_model.Meta.table_name: [{'key': {'S': 'present'}}]},
            'UnprocessedKeys': {},
        })
        assert [item.key for item in record_model.batch_get(['present'])] == ['present']
        stubber.assert_no_pending_responses()


def test_empty_input_does_not_request_a_page(record_model):
    client = record_model._get_connection().connection.client
    with Stubber(client) as stubber:
        assert list(record_model.batch_get([])) == []
        stubber.assert_no_pending_responses()


def test_provisioned_throughput_error_is_not_an_empty_result(record_model):
    client = record_model._get_connection().connection.client
    with Stubber(client) as stubber:
        stubber.add_client_error('batch_get_item', 'ProvisionedThroughputExceededException',
                                 'read capacity exhausted', http_status_code=400)
        with pytest.raises(GetError) as error:
            list(record_model.batch_get(['pending']))
        assert error.value.cause_response_code == 'ProvisionedThroughputExceededException'
        stubber.assert_no_pending_responses()


def test_explicit_null_item_list_is_not_a_valid_response(record_model):
    client = record_model._get_connection().connection.client
    with Stubber(client) as stubber:
        with pytest.raises(ParamValidationError):
            stubber.add_response('batch_get_item', {
                'Responses': {record_model.Meta.table_name: None}, 'UnprocessedKeys': {},
            })
