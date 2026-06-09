import aws_cdk as core
import aws_cdk.assertions as assertions

from serverless_data_pipeline.serverless_data_pipeline_stack import ServerlessDataPipelineStack

# example tests. To run these tests, uncomment this file along with the example
# resource in serverless_data_pipeline/serverless_data_pipeline_stack.py
def test_sqs_queue_created():
    app = core.App()
    stack = ServerlessDataPipelineStack(app, "serverless-data-pipeline")
    template = assertions.Template.from_stack(stack)

#     template.has_resource_properties("AWS::SQS::Queue", {
#         "VisibilityTimeout": 300
#     })
