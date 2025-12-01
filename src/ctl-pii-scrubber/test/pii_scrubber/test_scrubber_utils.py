import pytest
import dataclasses
from pii_scrubber.scrubber_utils import ScrubberUtils


@dataclasses.dataclass(frozen=True)
class ScrubberTestCaseV2:
    privateai_response: dict
    entity_to_revert: str
    expected_result: dict
    test_name: str   

@pytest.mark.parametrize(
    "test_case",
    [
        ScrubberTestCaseV2(
            privateai_response={},
            entity_to_revert="PHONE_NUMBER",
            expected_result={},
            test_name="empty privateai_response",
        ),
        ScrubberTestCaseV2(
            privateai_response=
                {
                    'entities': [{'processed_text': 'NAME_FAMILY_1', 'text': 'Watson', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'NAME_FAMILY', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my name is Dr. [NAME_FAMILY_1] and I am here to help you with your medical issue.'
                },
            entity_to_revert="PHONE_NUMBER",
            expected_result=
                {
                    'entities': [{'processed_text': 'NAME_FAMILY_1', 'text': 'Watson', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'NAME_FAMILY', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my name is Dr. [NAME_FAMILY_1] and I am here to help you with your medical issue.'
                },
            test_name="reponse w/o PHONE_NUMBER",
        ),
        ScrubberTestCaseV2(
            privateai_response=
                {
                    'entities': [{'processed_text': 'PHONE_NUMBER_1', 'text': '+14155551234', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my phone is [PHONE_NUMBER_1] and I am here to help you with your medical issue.'
                },
            entity_to_revert="PHONE_NUMBER",
            expected_result=
                {
                    'entities': [{'processed_text': 'PHONE_NUMBER_1', 'text': '+14155551234', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my phone is +14155551234 and I am here to help you with your medical issue.'
                },
            test_name="reponse w PHONE_NUMBER #1",
        ),
        ScrubberTestCaseV2(
            privateai_response=
                {
                    'entities': [
                        {'processed_text': 'PHONE_NUMBER_1', 'text': '+14155551234', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}},
                        {'processed_text': 'PHONE_NUMBER_2', 'text': '+12125551234', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}
                    ], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my phone is [PHONE_NUMBER_1] and I am here to help you with your medical issue. Also my phone is [PHONE_NUMBER_2].'
                }
            ,
            entity_to_revert="PHONE_NUMBER",
            expected_result=
                {
                    'entities': [
                        {'processed_text': 'PHONE_NUMBER_1', 'text': '+14155551234', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}},
                        {'processed_text': 'PHONE_NUMBER_2', 'text': '+12125551234', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}
                    ], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my phone is +14155551234 and I am here to help you with your medical issue. Also my phone is +12125551234.'
                },
            test_name="reponse w PHONE_NUMBER #2",
        ),        
    ],
    ids=lambda x: x.test_name,
)
def test_revert_srubbing(test_case: ScrubberTestCaseV2):
    result = ScrubberUtils.revert_scrubbing(privateai_reponse=test_case.privateai_response, entity_to_revert=test_case.entity_to_revert)
    assert result == test_case.expected_result
