from aws_cdk import (
    Stack, Duration, RemovalPolicy,
    aws_s3 as s3,
    aws_lambda as _lambda,
    aws_lambda_event_sources as eventsources,
    aws_dynamodb as dynamodb,
    aws_iam as iam,
    aws_glue as glue,
    aws_sqs as sqs,
    aws_cloudwatch as cloudwatch,
    aws_cloudwatch_actions as cw_actions,
    aws_sns as sns,
    aws_sns_subscriptions as subscriptions,
)
from constructs import Construct


class ServerlessDataPipelineStack(Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs):
        super().__init__(scope, construct_id, **kwargs)

        # ── 1. S3: Raw landing zone ──────────────────────────────────
        raw_bucket = s3.Bucket(self, "RawBucket",
            bucket_name=f"data-pipeline-raw-{self.account}",
            versioned=True,
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            removal_policy=RemovalPolicy.RETAIN,
            lifecycle_rules=[s3.LifecycleRule(
                id="expire-raw-after-90-days",
                expiration=Duration.days(90),
                noncurrent_version_expiration=Duration.days(30),
            )],
        )

        # ── 2. S3: Processed (Parquet) zone ─────────────────────────
        processed_bucket = s3.Bucket(self, "ProcessedBucket",
            bucket_name=f"data-pipeline-processed-{self.account}",
            versioned=False,
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            removal_policy=RemovalPolicy.RETAIN,
        )

        # ── 3. DynamoDB: Fast-lookup table ───────────────────────────
        metrics_table = dynamodb.Table(self, "MetricsTable",
            table_name="DataPipelineMetrics",
            partition_key=dynamodb.Attribute(
                name="pk", type=dynamodb.AttributeType.STRING
            ),
            sort_key=dynamodb.Attribute(
                name="sk", type=dynamodb.AttributeType.STRING
            ),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            point_in_time_recovery_specification=dynamodb.PointInTimeRecoverySpecification(
                point_in_time_recovery_enabled=True,
            ),
            removal_policy=RemovalPolicy.RETAIN,
        )

        # ── 4. SQS Dead-Letter Queue for Lambda failures ─────────────
        dlq = sqs.Queue(self, "TransformDLQ",
            queue_name="data-pipeline-dlq",
            retention_period=Duration.days(14),
        )

        # ── 5. Lambda: Transformation function ──────────────────────
        # Dependencies (pandas, pyarrow, aws-lambda-powertools) are bundled
        # directly into the lambda/ folder using:
        #   pip install pandas pyarrow aws-lambda-powertools \
        #       --target lambda/ \
        #       --platform manylinux2014_x86_64 \
        #       --implementation cp --python-version 3.12 \
        #       --only-binary=:all: --upgrade
        transform_fn = _lambda.Function(self, "TransformFn",
            function_name="data-pipeline-transform",
            runtime=_lambda.Runtime.PYTHON_3_12,
            handler="transform.handler",
            code=_lambda.Code.from_asset(
                "lambda",
                exclude=[
                    "*.pyc",
                    "**/__pycache__",
                    "**/*.dist-info",
                    "**/*.egg-info",
                    "**/*.pyx",
                    "**/*.pxd",
                    "**/tests",
                    "**/test_*",
                ],
            ),
            memory_size=512,
            timeout=Duration.minutes(5),
            environment={
                "PROCESSED_BUCKET": processed_bucket.bucket_name,
                "METRICS_TABLE": metrics_table.table_name,
                "LOG_LEVEL": "INFO",
                "POWERTOOLS_SERVICE_NAME": "data-pipeline",
            },
            dead_letter_queue=dlq,
            retry_attempts=2,
            tracing=_lambda.Tracing.ACTIVE,
        )

        # ── 6. S3 Event triggers (.json and .csv) ────────────────────
        transform_fn.add_event_source(
            eventsources.S3EventSource(raw_bucket,
                events=[s3.EventType.OBJECT_CREATED],
                filters=[s3.NotificationKeyFilter(suffix=".json")],
            )
        )
        transform_fn.add_event_source(
            eventsources.S3EventSource(raw_bucket,
                events=[s3.EventType.OBJECT_CREATED],
                filters=[s3.NotificationKeyFilter(suffix=".csv")],
            )
        )

        # ── 7. IAM: Least-privilege ───────────────────────────────────
        raw_bucket.grant_read(transform_fn)
        processed_bucket.grant_write(transform_fn)
        metrics_table.grant_write_data(transform_fn)

        # ── 8. Glue Database + Crawler ───────────────────────────────
        glue.CfnDatabase(self, "GlueDB",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name="data_pipeline_db",
                description="Processed data catalog",
            ),
        )

        glue_role = iam.Role(self, "GlueCrawlerRole",
            assumed_by=iam.ServicePrincipal("glue.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSGlueServiceRole"
                )
            ],
        )
        processed_bucket.grant_read(glue_role)

        glue.CfnCrawler(self, "GlueCrawler",
            name="data-pipeline-crawler",
            role=glue_role.role_arn,
            database_name="data_pipeline_db",
            schedule=glue.CfnCrawler.ScheduleProperty(
                schedule_expression="cron(0 */6 * * ? *)"
            ),
            targets=glue.CfnCrawler.TargetsProperty(
                s3_targets=[glue.CfnCrawler.S3TargetProperty(
                    path=f"s3://{processed_bucket.bucket_name}/data/"
                )]
            ),
        )

        # ── 9. CloudWatch Alarms + SNS Alerts ────────────────────────
        alert_topic = sns.Topic(self, "AlertTopic",
            display_name="Pipeline Alerts",
        )
        # Uncomment and set your email after first deploy, then re-deploy:
        # alert_topic.add_subscription(subscriptions.EmailSubscription("you@example.com"))

        cloudwatch.Alarm(self, "LambdaErrorAlarm",
            metric=transform_fn.metric_errors(period=Duration.minutes(5)),
            evaluation_periods=1,
            threshold=1,
            alarm_description="Lambda transform is erroring",
            treat_missing_data=cloudwatch.TreatMissingData.NOT_BREACHING,
        ).add_alarm_action(cw_actions.SnsAction(alert_topic))

        cloudwatch.Alarm(self, "DLQAlarm",
            metric=dlq.metric_approximate_number_of_messages_visible(
                period=Duration.minutes(5)
            ),
            evaluation_periods=1,
            threshold=1,
            alarm_description="Files in DLQ — manual investigation needed",
        ).add_alarm_action(cw_actions.SnsAction(alert_topic))