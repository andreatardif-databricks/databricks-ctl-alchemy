import pytest
import dataclasses
from pii_scrubber.privatai_config_utils import PrivateAIConfigUtils

@dataclasses.dataclass(frozen=True)
class TestCaseV1:
    url: str
    config: dict
    expected_result: dict
    test_name: str

@pytest.mark.parametrize(
    "test_case",
    [
        TestCaseV1(
            url="https://api.private.ai:443",
            config={},
            expected_result={
                "text": [],
                "link_batch": False,
            },
            test_name="empty config",
        ),
        TestCaseV1(
            url="https://api.private.ai:443",
            config={"link_batch": True},
            expected_result={
                "text": [],
                "link_batch": True,
            },
            test_name="link_batch=True",
        ),
        TestCaseV1(
            url="https://api.private.ai:443",
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME", "NAME_GIVEN", "NAME_FAMILY"],
                        }
                    ],
                    "return_entity": False,
                },
            },
            expected_result={
                "text": [],
                "link_batch": False,
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME", "NAME_GIVEN", "NAME_FAMILY"],
                        }
                    ],
                    "return_entity": False,
                },
            },
            test_name="with entity_detection",
        ),
    ],
    ids=lambda x: x.test_name,
)
def test_get_payload_template(test_case: TestCaseV1):
    template = PrivateAIConfigUtils.get_payload_template(test_case.config)
    assert template == test_case.expected_result

@pytest.mark.parametrize(
    "test_case",
    [
        TestCaseV1(
            url="https://api.private.ai:443",
            config={},
            expected_result=False,
            test_name="empty config",
        ), 
        TestCaseV1(
            url="https://api.private.ai:443",
            config={
                "return_entity": False,
            },
            expected_result=False,
            test_name="return_entity=False",
        ),      
        TestCaseV1(
            url="https://api.private.ai:443",
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["CONDITION", "DATE_INTERVAL"]
                        }
                    ]
                },
                "return_entity": False,
            },
            expected_result=False,
            test_name="with DISABLED, no PHONE_NUMBER",
        ),
         TestCaseV1(
            url="https://api.private.ai:443",
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["CONDITION", "PHONE_NUMBER"]
                        }
                    ]
                },
                "return_entity": False,
            },
            expected_result=False,
            test_name="with DISABLED, with PHONE_NUMBER",
        ),
        TestCaseV1(
            url="https://api.private.ai:443",
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "ENABLE",
                            "value": ["CONDITION", "DATE_INTERVAL"]
                        }
                    ]
                },
                "return_entity": False,
            },
            expected_result=False,
            test_name="with ENABLED, no PHONE_NUMBERr",
        ),
        TestCaseV1(
            url="https://api.private.ai:443",
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "ENABLE",
                            "value": ["PHONE_NUMBER", "DATE_INTERVAL"]
                        }
                    ]
                },
                "return_entity": False,
            },
            expected_result=True,
            test_name="with ENABLED, with PHONE_NUMBER #1",
        ),
        TestCaseV1(
            url="https://api.private.ai:443",
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["CONDITION", "DATE_INTERVAL"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["PHONE_NUMBER", "DATE_INTERVAL"]
                        }
                    ]
                },
                "return_entity": False,
            },
            expected_result=True,
            test_name="with ENABLED, with PHONE_NUMBER #2",
        ),
        TestCaseV1(
            url="https://api.private.ai:443",
            config={
                'entity_detection': {
                    'entity_types': [
                        {
                            'type': 'DISABLE',
                            'value': [
                                'CONDITION',
                                'DATE_INTERVAL', 
                                'DATE',
                                'DRUG',
                                'GENDER',
                                'SEXUALITY',
                                'INJURY',
                                'LOCATION_CITY',
                                'LOCATION_COUNTRY',
                                'LOCATION_STATE',
                                'LOCATION_ZIP',
                                'MEDICAL_PROCESS',
                                'ORIGIN',
                                'PHYSICAL_ATTRIBUTE',
                                'POLITICAL_AFFILIATION',
                                'RELIGION'
                            ]
                        },
                        {
                            'type': 'ENABLE',
                            'value': [
                                'EMAIL_ADDRESS',
                                'HEALTHCARE_NUMBER',
                                'IP_ADDRESS',
                                'LANGUAGE',
                                'LOCATION_ADDRESS_STREET',
                                'NAME',
                                'NAME_FAMILY',
                                'NAME_GIVEN',
                                'NUMERICAL_PII',
                                'PASSPORT_NUMBER',
                                'SSN',
                                'USERNAME',
                                'URL',
                                'PHONE_NUMBER'
                            ]
                        }
                    ],
                    'return_entity': False
                },
                'link_batch': True
            },
            expected_result=True,
            test_name="with ENABLED, with PHONE_NUMBER #3",
        ),
    ],
    ids=lambda x: x.test_name,
)
def test_has_phone_number_enabled(test_case: TestCaseV1):
    
    assert PrivateAIConfigUtils.has_phone_number_enabled(test_case.config) == test_case.expected_result

@dataclasses.dataclass(frozen=True)
class TestCaseV2:
    config: dict
    enable_entities: list[str]
    disable_entities: list[str]
    expected_result: dict
    test_name: str


@pytest.mark.parametrize(
    "test_case",
    [
        TestCaseV2(
            config={},
            enable_entities=[],
            disable_entities=[],
            expected_result={},
            test_name="empty config #1",
        ),
        TestCaseV2(
            config={},
            enable_entities=["PHONE_NUMBER"],
            disable_entities=["NAME"],
            expected_result={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            test_name="empty config #2",
        ),
        TestCaseV2(
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            enable_entities=["PHONE_NUMBER"],
            disable_entities=["NAME"],
            expected_result={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            test_name="no changes #1",
        ),   
        TestCaseV2(
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            enable_entities=["URL"],
            disable_entities=[],
            expected_result={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["URL", "PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            test_name="add ENABLED",
        ),
        TestCaseV2(
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            enable_entities=[],
            disable_entities=["URL"],
            expected_result={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME", "URL"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            test_name="add DISABLED",
        ),
        TestCaseV2(
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            enable_entities=["NAME"],
            disable_entities=["URL"],
            expected_result={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["URL"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["NAME", "PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            test_name="Priority of ENABLED",
        ),
        TestCaseV2(
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME"]
                        },
                        {
                            "type": "ENABLE",
                            "value": []
                        }
                    ],
                    "return_entity": True
                }
            },
            enable_entities=[],
            disable_entities=["URL"],
            expected_result={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["URL", "NAME"]
                        },
                        {
                            "type": "ENABLE",
                            "value": []
                        }
                    ],
                    "return_entity": True
                }
            },
            test_name="empty ENABLED",
        ),
        TestCaseV2(
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            enable_entities=[],
            disable_entities=["PHONE_NUMBER"],
            expected_result={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME", "PHONE_NUMBER"]
                        },
                        {
                            "type": "ENABLE",
                            "value": []
                        }
                    ],
                    "return_entity": True
                }
            },
            test_name="add DISABLED to already existing #1",
        ),
        TestCaseV2(
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["PHONE_NUMBER", "URL"]
                        }
                    ],
                    "return_entity": True
                }
            },
            enable_entities=[],
            disable_entities=["PHONE_NUMBER"],
            expected_result={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME", "PHONE_NUMBER"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["URL"]
                        }
                    ],
                    "return_entity": True
                }
            },
            test_name="add DISABLED to already existing #2",
        ),
        TestCaseV2(
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            enable_entities=["URL"],
            disable_entities=["PHONE_NUMBER", "URL"],
            expected_result={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["NAME", "PHONE_NUMBER"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["URL"]
                        }
                    ],
                    "return_entity": True
                }
            },
            test_name="overwrite DISABLE",
        ),
        TestCaseV2(
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["CONDITION", "DATE_INTERVAL", "DATE", "DRUG", "GENDER", "SEXUALITY", "INJURY", "LOCATION_CITY", "LOCATION_COUNTRY", "LOCATION_STATE", "LOCATION_ZIP", "MEDICAL_PROCESS", "ORIGIN", "PHYSICAL_ATTRIBUTE", "POLITICAL_AFFILIATION", "RELIGION"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["EMAIL_ADDRESS", "HEALTHCARE_NUMBER", "IP_ADDRESS", "LANGUAGE", "LOCATION_ADDRESS_STREET", "NAME", "NAME_FAMILY", "NAME_GIVEN", "NUMERICAL_PII", "PASSPORT_NUMBER", "SSN", "USERNAME", "URL", "PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            enable_entities=[],
            disable_entities=["URL"],
            expected_result={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["CONDITION", "DATE_INTERVAL", "DATE", "DRUG", "GENDER", "SEXUALITY", "INJURY", "LOCATION_CITY", "LOCATION_COUNTRY", "LOCATION_STATE", "LOCATION_ZIP", "MEDICAL_PROCESS", "ORIGIN", "PHYSICAL_ATTRIBUTE", "POLITICAL_AFFILIATION", "RELIGION", "URL"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["EMAIL_ADDRESS", "HEALTHCARE_NUMBER", "IP_ADDRESS", "LANGUAGE", "LOCATION_ADDRESS_STREET", "NAME", "NAME_FAMILY", "NAME_GIVEN", "NUMERICAL_PII", "PASSPORT_NUMBER", "SSN", "USERNAME", "PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            test_name="disable URL",
        ),
        TestCaseV2(
            config={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["CONDITION", "DATE_INTERVAL", "DATE", "DRUG", "GENDER", "SEXUALITY", "INJURY", "LOCATION_CITY", "LOCATION_COUNTRY", "LOCATION_STATE", "LOCATION_ZIP", "MEDICAL_PROCESS", "ORIGIN", "PHYSICAL_ATTRIBUTE", "POLITICAL_AFFILIATION", "RELIGION"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["EMAIL_ADDRESS", "HEALTHCARE_NUMBER", "IP_ADDRESS", "LANGUAGE", "LOCATION_ADDRESS_STREET", "NAME", "NAME_FAMILY", "NAME_GIVEN", "NUMERICAL_PII", "PASSPORT_NUMBER", "SSN", "USERNAME", "URL", "PHONE_NUMBER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            enable_entities=["GENDER"],
            disable_entities=[],
            expected_result={
                "entity_detection": {
                    "entity_types": [
                        {
                            "type": "DISABLE",
                            "value": ["CONDITION", "DATE_INTERVAL", "DATE", "DRUG", "SEXUALITY", "INJURY", "LOCATION_CITY", "LOCATION_COUNTRY", "LOCATION_STATE", "LOCATION_ZIP", "MEDICAL_PROCESS", "ORIGIN", "PHYSICAL_ATTRIBUTE", "POLITICAL_AFFILIATION", "RELIGION"]
                        },
                        {
                            "type": "ENABLE",
                            "value": ["EMAIL_ADDRESS", "HEALTHCARE_NUMBER", "IP_ADDRESS", "LANGUAGE", "LOCATION_ADDRESS_STREET", "NAME", "NAME_FAMILY", "NAME_GIVEN", "NUMERICAL_PII", "PASSPORT_NUMBER", "SSN", "USERNAME", "URL", "PHONE_NUMBER", "GENDER"]
                        }
                    ],
                    "return_entity": True
                }
            },
            test_name="enable URL",
        ),
    ],
    ids=lambda x: x.test_name,
)
def test_merge_entity_types_into_config(test_case: TestCaseV2):
    # sort is needed due to different order of entities in lists, which leads to an assert error
    def _sort_nested_lists(obj):
        if isinstance(obj, dict):
            # Sort dictionary items by key to ensure consistent ordering
            return {k: _sort_nested_lists(v) for k, v in sorted(obj.items())}
        elif isinstance(obj, list):
            # For lists of dictionaries, convert dicts to tuples for comparison
            if obj and isinstance(obj[0], dict):
                return sorted(tuple(sorted(_sort_nested_lists(d).items())) for d in obj)
            return sorted(_sort_nested_lists(x) for x in obj)
        return obj
    
    result = PrivateAIConfigUtils.merge_entity_types_into_config(
        config=test_case.config, 
        enable_entities=test_case.enable_entities, 
        disable_entities=test_case.disable_entities)
    
    assert _sort_nested_lists(result) == _sort_nested_lists(test_case.expected_result)
