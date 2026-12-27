from __future__ import annotations
from typing import Any

from typing_extensions import assert_type


def test_number_attribute() -> None:
    from pynamodb.attributes import NumberAttribute
    from pynamodb.models import Model

    class MyModel(Model):
        my_attr = NumberAttribute()

    assert_type(MyModel.my_attr, NumberAttribute)
    assert_type(MyModel().my_attr, float)


def test_unicode_attribute() -> None:
    from pynamodb.attributes import UnicodeAttribute
    from pynamodb.models import Model

    class MyModel(Model):
        my_attr = UnicodeAttribute()

    assert_type(MyModel.my_attr, UnicodeAttribute)
    assert_type(MyModel().my_attr, str)


def test_map_attribute() -> None:
    from pynamodb.attributes import MapAttribute, UnicodeAttribute
    from pynamodb.models import Model

    class MySubMap(MapAttribute):
        s = UnicodeAttribute()

    class MyMap(MapAttribute):
        m2 = MySubMap()

    class MyModel(Model):
        m1 = MyMap()

    assert_type(MyModel.m1, MyMap)
    assert_type(MyModel().m1, MyMap)
    assert_type(MyModel.m1.m2, MySubMap)
    assert_type(MyModel().m1.m2, MySubMap)
    assert_type(MyModel.m1.m2.s, str)
    assert_type(MyModel().m1.m2.s, str)

    assert_type(MyMap.m2, MySubMap)
    assert_type(MyMap().m2, MySubMap)

    assert_type(MySubMap.s, UnicodeAttribute)
    assert_type(MySubMap().s, str)


def test_list_attribute() -> None:
    from pynamodb.attributes import ListAttribute, MapAttribute, UnicodeAttribute
    from pynamodb.models import Model

    class MyMap(MapAttribute):
        my_sub_attr = UnicodeAttribute()

    class MyModel(Model):
        my_list = ListAttribute(of=MyMap)
        my_untyped_list = ListAttribute()  # type: ignore[var-annotated]

    assert_type(MyModel.my_list, ListAttribute[MyMap])
    assert_type(MyModel().my_list, list[MyMap])
    assert_type(MyModel().my_list[0].my_sub_attr, str)
    MyModel().my_list = [MyMap()]
    MyModel().my_list = None
    MyModel.my_list.set([MyMap()])
    MyModel.my_list.is_in([MyMap()])

    # Untyped lists are not well-supported yet
    assert_type(MyModel().my_untyped_list[0].my_sub_attr, Any)
    MyModel.my_untyped_list.set([1, 'a'])


def test_list_attribute_of_scalars() -> None:
    from pynamodb.attributes import ListAttribute, NumberAttribute, UnicodeAttribute
    from pynamodb.models import Model

    class MyModel(Model):
        my_numbers = ListAttribute(of=NumberAttribute)
        my_other_numbers = ListAttribute(of=NumberAttribute)
        my_strings = ListAttribute(of=UnicodeAttribute)
        my_annotated: ListAttribute[NumberAttribute] = ListAttribute(of=NumberAttribute)
        my_annotated_no_of: ListAttribute[UnicodeAttribute] = ListAttribute()
        my_value_annotated: ListAttribute[str] = ListAttribute()

    assert_type(MyModel.my_numbers, ListAttribute[NumberAttribute])
    assert_type(MyModel.my_strings, ListAttribute[UnicodeAttribute])
    assert_type(MyModel.my_value_annotated, ListAttribute[str])
    assert_type(MyModel().my_numbers, list[float])
    assert_type(MyModel().my_strings, list[str])
    assert_type(MyModel().my_annotated, list[float])
    assert_type(MyModel().my_annotated_no_of, list[str])
    assert_type(MyModel().my_value_annotated, list[str])

    MyModel().my_numbers = [1.0]
    MyModel().my_numbers = None
    MyModel().my_strings = ['a']
    MyModel().my_annotated_no_of = ['a']
    MyModel().my_value_annotated = ['a']
    MyModel().my_value_annotated = None
    MyModel().my_numbers = ['a']  # type: ignore[list-item]
    MyModel().my_strings = [1.0]  # type: ignore[list-item]
    MyModel().my_annotated_no_of = [1.0]  # type: ignore[list-item]
    MyModel().my_value_annotated = [1.0]  # type: ignore[list-item]

    MyModel.my_numbers.set([1.0])
    MyModel.my_numbers.set(MyModel.my_other_numbers)
    MyModel.my_numbers.set(MyModel.my_numbers.append([1.0]))
    MyModel.my_strings.set(['a'])
    MyModel.my_annotated_no_of.set(['a'])
    MyModel.my_value_annotated.set(['a'])
    MyModel.my_numbers.set(['a'])  # type: ignore[list-item]
    MyModel.my_numbers.set(MyModel.my_strings)  # type: ignore[arg-type]
    MyModel.my_strings.set([1.0])  # type: ignore[list-item]
    MyModel.my_value_annotated.set([1.0])  # type: ignore[list-item]

    MyModel.my_numbers.is_in([1.0])
    MyModel.my_strings.is_in(['a'])
    MyModel.my_annotated_no_of.is_in(['a'])
    MyModel.my_value_annotated.is_in(['a'])
    MyModel.my_numbers.is_in(['a'])  # type: ignore[list-item]
    MyModel.my_strings.is_in([1.0])  # type: ignore[list-item]
    MyModel.my_value_annotated.is_in([1.0])  # type: ignore[list-item]
