import logging
import sys

logger = logging.getLogger(__name__)
logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)


def get_secret_from_aws_secret_manager(secret_arn: str, aws_region: str) -> str:
    """
    Returns value from secret which is located in AWS Secret Manager
    :param secret_arn:
    :param aws_region:
    :return: secret value
    """

    try:
        import boto3
    except ImportError as e:
        raise ImportError(
            "boto3 is required to use AWS Secret Manager functionality"
        ) from e
    try:
        from botocore.exceptions import (
            ClientError,
            NoCredentialsError,
            PartialCredentialsError,
        )
    except ImportError as e:
        raise ImportError("botocore is required to handle AWS exceptions") from e

    try:
        client = boto3.client(service_name="secretsmanager", region_name=aws_region)
        secret = client.get_secret_value(SecretId=secret_arn)["SecretString"]
        logger.info(
            f"Value from AWS Secret manager has been received successfully from arn: {secret_arn}"
        )
    except ClientError as e:
        # Handle AWS client errors (e.g., access denied, secret not found)
        logger.error(f"AWS ClientError occurred: {e.response['Error']['Message']}")
        raise
    except NoCredentialsError:
        # Handle missing AWS credentials
        logger.error(
            "AWS credentials not found. Please check your credential configuration."
        )
        raise
    except PartialCredentialsError:
        # Handle incomplete AWS credentials
        logger.error(
            "Incomplete AWS credentials provided. Please check your credential configuration."
        )
        raise
    except Exception as e:
        # Catch-all for any other unexpected errors
        logger.error(f"An unexpected error occurred: {str(e)}")
        raise
    return secret


def get_secret_from_databricks_secret_manager(
    *, secret_scope: str, secret_key: str, dbutils
) -> str:
    """
    Returns value from secret which is located in Databricks Secret Manager
    :param secret_scope:
    :param secret_key:
    :return: secret value
    """
    secret = dbutils.secrets.get(scope=secret_scope, key=secret_key)
    logger.info(
        f"Value for key:{secret_key} from Databricks Secret manager has been received successfully from scope: {secret_scope}"
    )
    return secret
