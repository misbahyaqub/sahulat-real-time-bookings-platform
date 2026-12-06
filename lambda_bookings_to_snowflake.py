import json
import os
from urllib.parse import unquote_plus

import boto3
import snowflake.connector
from cryptography.hazmat.primitives import serialization

sqs = boto3.client("sqs")
s3 = boto3.client("s3")
secrets = boto3.client("secretsmanager")

QUEUE_URL = os.environ["QUEUE_URL"]
SECRET_NAME = os.environ["SECRET_NAME"]

# Stop starting new files when less than this many ms remain,
# so Lambda never gets killed halfway through a transaction.
SAFETY_MS = 25000


def get_snowflake_connection():
    secret = json.loads(
        secrets.get_secret_value(SecretId=SECRET_NAME)["SecretString"]
    )

    private_key = serialization.load_pem_private_key(
        secret["private_key"].encode(),
        password=None,
    )

    private_key_der = private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )

    return snowflake.connector.connect(
        user=secret["user"],
        account=secret["account"],
        private_key=private_key_der,
        warehouse=secret["warehouse"],
        database=secret["database"],
        schema=secret["schema"],
        role=secret["role"],
        autocommit=False,          # real transactions: commit or rollback together
        login_timeout=20,
        network_timeout=40,
    )


def get_bucket_and_key(message_body):
    """Body = SNS envelope -> Message = router payload (or raw S3 event)."""
    envelope = json.loads(message_body)
    payload = json.loads(envelope["Message"]) if "Message" in envelope else envelope

    if "bucket" in payload and "key" in payload:
        return payload["bucket"], unquote_plus(payload["key"])

    # fallback: raw S3 ObjectCreated event
    record = payload["Records"][0]["s3"]
    return record["bucket"]["name"], unquote_plus(record["object"]["key"])


MERGE_SQL = """
MERGE INTO BOOKINGS target
USING (
    SELECT *
    FROM STG_BOOKINGS
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY BOOKING_ID ORDER BY BOOKED_AT DESC
    ) = 1
) source
ON target.BOOKING_ID = source.BOOKING_ID
WHEN MATCHED THEN UPDATE SET
    target.STATUS = source.STATUS,
    target.QUOTED_PRICE_PKR = source.QUOTED_PRICE_PKR,
    target.UPDATED_AT = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    BOOKING_ID, CUSTOMER_ID, PROVIDER_ID,
    SERVICE_ID, AREA, BOOKED_AT,
    SCHEDULED_FOR, STATUS,
    QUOTED_PRICE_PKR, CHANNEL
) VALUES (
    source.BOOKING_ID, source.CUSTOMER_ID,
    source.PROVIDER_ID, source.SERVICE_ID,
    source.AREA, source.BOOKED_AT,
    source.SCHEDULED_FOR, source.STATUS,
    source.QUOTED_PRICE_PKR, source.CHANNEL
)
"""


def lambda_handler(event, context):

    response = sqs.receive_message(
        QueueUrl=QUEUE_URL,
        MaxNumberOfMessages=10,
        WaitTimeSeconds=5,
    )

    messages = response.get("Messages", [])

    if not messages:
        print("No messages available")
        return {"processed": 0}

    connection = get_snowflake_connection()
    cursor = connection.cursor()
    processed = 0
    failed = 0

    try:
        for index, message in enumerate(messages):

            # Out of time: release the rest immediately so they are retried next run
            if context.get_remaining_time_in_millis() < SAFETY_MS:
                print("Low on time, releasing remaining messages")
                for rest in messages[index:]:
                    try:
                        sqs.change_message_visibility(
                            QueueUrl=QUEUE_URL,
                            ReceiptHandle=rest["ReceiptHandle"],
                            VisibilityTimeout=0,
                        )
                    except Exception as release_error:
                        print(f"Release failed: {release_error}")
                break

            key = "unknown"
            try:
                bucket, key = get_bucket_and_key(message["Body"])

                file_response = s3.get_object(Bucket=bucket, Key=key)
                file_data = json.loads(file_response["Body"].read())

                contract = file_data["contract"]
                bookings = file_data["bookings"]

                # 1) audit row, idempotent per file
                cursor.execute(
                    "DELETE FROM RAW_BOOKING_FILES WHERE FILE_NAME = %s", (key,)
                )
                cursor.execute(
                    """
                    INSERT INTO RAW_BOOKING_FILES
                    (FILE_NAME, SOURCE, RECORD_COUNT, FILE_STATUS)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (
                        key,
                        contract["source"],
                        contract["record_count"],
                        contract["status"],
                    ),
                )

                # 2) staging holds ONLY this file (DELETE, not TRUNCATE:
                #    TRUNCATE would commit the transaction early)
                cursor.execute("DELETE FROM STG_BOOKINGS")

                rows = [
                    (
                        b["booking_id"],
                        b["customer_id"],
                        b["provider_id"],
                        b["service_id"],
                        b["area"],
                        b["booked_at"],
                        b["scheduled_for"],
                        b["status"],
                        b["quoted_price_pkr"],
                        b["channel"],
                    )
                    for b in bookings
                ]

                cursor.executemany(
                    """
                    INSERT INTO STG_BOOKINGS
                    (BOOKING_ID, CUSTOMER_ID, PROVIDER_ID,
                     SERVICE_ID, AREA, BOOKED_AT,
                     SCHEDULED_FOR, STATUS,
                     QUOTED_PRICE_PKR, CHANNEL)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    """,
                    rows,
                )

                # 3) MERGE with deduplicated source
                cursor.execute(MERGE_SQL)

                connection.commit()

                # 4) delete from queue ONLY after successful MERGE + commit
                sqs.delete_message(
                    QueueUrl=QUEUE_URL,
                    ReceiptHandle=message["ReceiptHandle"],
                )

                processed += 1
                print(f"Processed: {key} ({len(rows)} rows)")

            except Exception as error:
                failed += 1
                try:
                    connection.rollback()
                except Exception:
                    pass
                # message NOT deleted -> returns to queue, goes to DLQ after maxReceiveCount
                print(f"Message failed ({key}): {str(error)}")

    finally:
        cursor.close()
        connection.close()

    print(f"Done. processed={processed} failed={failed}")
    return {"processed": processed, "failed": failed}
