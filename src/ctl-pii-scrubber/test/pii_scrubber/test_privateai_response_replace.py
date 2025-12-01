import pytest
import dataclasses
from pii_scrubber.privateai_response_replace import PrivateAIResponsePhoneNumberReplaceStrategy

@dataclasses.dataclass(frozen=True)
class ScrubberTestCaseV1:
    privateai_response: dict
    expected_result: dict
    test_name: str    


@pytest.mark.parametrize(
    "test_case",
    [
        ScrubberTestCaseV1(
            privateai_response={},
            expected_result={},
            test_name="empty privateai_response",
        ),
        ScrubberTestCaseV1(
            privateai_response=
                {
                    'entities': [{'processed_text': 'NAME_FAMILY_1', 'text': 'Watson', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'NAME_FAMILY', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my name is Dr. [NAME_FAMILY_1] and I am here to help you with your medical issue.'
                },
            expected_result={
                    'entities': [{'processed_text': 'NAME_FAMILY_1', 'text': 'Watson', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'NAME_FAMILY', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my name is Dr. [NAME_FAMILY_1] and I am here to help you with your medical issue.'
                },
            test_name="reponse w/o PHONE_NUMBER",
        ),
        ScrubberTestCaseV1(
            privateai_response=
                {
                    'entities': [{'processed_text': 'PHONE_NUMBER_1', 'text': '+14155551234', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my phone is [PHONE_NUMBER_1] and I am here to help you with your medical issue.'
                },
            expected_result=
                {
                    'entities': [{'processed_text': 'PHONE_NUMBER_1', 'text': '+14155551234', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my phone is [San Francisco, CA] and I am here to help you with your medical issue.'
                },
            test_name="reponse w PHONE_NUMBER #1",
        ),
        ScrubberTestCaseV1(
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
                },
            expected_result=
                {
                    'entities': [
                        {'processed_text': 'PHONE_NUMBER_1', 'text': '+14155551234', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}},
                        {'processed_text': 'PHONE_NUMBER_2', 'text': '+12125551234', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}
                    ], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my phone is [San Francisco, CA] and I am here to help you with your medical issue. Also my phone is [New York, NY].'
                },
            test_name="reponse w PHONE_NUMBER #2",
        ),
        ScrubberTestCaseV1(
            privateai_response=
                {
                    'entities': [{'processed_text': 'PHONE_NUMBER_1', 'text': 'aaaaaa', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my phone is [PHONE_NUMBER_1] and I am here to help you with your medical issue.'
                },
            expected_result=
                {
                    'entities': [{'processed_text': 'PHONE_NUMBER_1', 'text': 'aaaaaa', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my phone is [PHONE_NUMBER_1] and I am here to help you with your medical issue.'
                },
            test_name="Wrong PHONE_NUMBER #1",
        ),
        ScrubberTestCaseV1(
            privateai_response=
                {
                    'entities': [{'processed_text': 'PHONE_NUMBER_1', 'text': '1234', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my phone is [PHONE_NUMBER_1] and I am here to help you with your medical issue.'
                },
            expected_result=
                {
                    'entities': [{'processed_text': 'PHONE_NUMBER_1', 'text': '1234', 'location': {'stt_idx': 21, 'end_idx': 27, 'stt_idx_processed': 21, 'end_idx_processed': 36}, 'best_label': 'PHONE_NUMBER', 'labels': {'NAME': 0.9284, 'NAME_FAMILY': 0.9182}}], 
                    'entities_present': True, 
                    'characters_processed': 78, 
                    'languages_detected': {'en': 0.9746801853179932}, 
                    'processed_text': 'Hello my phone is [PHONE_NUMBER_1] and I am here to help you with your medical issue.'
                },
            test_name="Wrong PHONE_NUMBER #2",
        ),
    ],
    ids=lambda x: x.test_name,
)
def test_replace_phone_numbers(test_case: ScrubberTestCaseV1):
    replace_strategy = PrivateAIResponsePhoneNumberReplaceStrategy(phone_number_region="US")
    result = replace_strategy.run(privateai_reponse=test_case.privateai_response)
    assert result == test_case.expected_result

