"""ECS Container Insights support for AWS Batch compute environments."""

import constructs
from aws_cdk import Fn
from aws_cdk import aws_batch as batch
from aws_cdk import aws_logs as logs
from aws_cdk import custom_resources as cr

_CLUSTER_ARN_FIELD = "computeEnvironments.0.ecsClusterArn"


class ContainerInsightsLogRetention(constructs.Construct):
    """Set the retention of a Batch compute environment's Container Insights performance logs.

    ECS writes per-task CPU and memory records to
    ``/aws/ecs/containerinsights/<cluster>/performance``, a log group that ECS creates itself
    with a 1-day retention. Batch names the cluster ``AWSBatch-<compute environment>-<id>``,
    and CloudFormation does not return it (``ComputeEnvironmentArn`` is the only read-only
    property of ``AWS::Batch::ComputeEnvironment``). So a custom resource looks the cluster up
    with ``batch:DescribeComputeEnvironments``, and ``logs.LogRetention`` sets the retention,
    creating the log group first if ECS has not yet.

    The compute environment ARN is the lookup's input, so both steps run again when the
    compute environment is replaced.

    Attributes:
        log_group_name (str): The performance log group name, a token resolved at deploy time.
    """

    def __init__(
        self,
        scope: constructs.Construct,
        id: str,
        compute_environment: batch.IComputeEnvironment,
        retention: logs.RetentionDays,
    ) -> None:
        """Initialize the construct.

        Args:
            scope (constructs.Construct): The construct scope.
            id (str): The construct ID.
            compute_environment (batch.IComputeEnvironment): Compute environment whose
                Container Insights performance logs to keep.
            retention (logs.RetentionDays): How long to keep the performance logs.
        """
        super().__init__(scope, id)
        compute_environment_arn = compute_environment.compute_environment_arn
        lookup = cr.AwsCustomResource(
            self,
            "ClusterLookup",
            on_update=cr.AwsSdkCall(
                service="Batch",
                action="describeComputeEnvironments",
                parameters={"computeEnvironments": [compute_environment_arn]},
                physical_resource_id=cr.PhysicalResourceId.of(compute_environment_arn),
                output_paths=[_CLUSTER_ARN_FIELD],
            ),
            policy=cr.AwsCustomResourcePolicy.from_sdk_calls(
                resources=cr.AwsCustomResourcePolicy.ANY_RESOURCE
            ),
            install_latest_aws_sdk=False,
        )
        # arn:aws:ecs:<region>:<account>:cluster/<cluster name>
        cluster_name = Fn.select(1, Fn.split("/", lookup.get_response_field(_CLUSTER_ARN_FIELD)))
        self.log_group_name = Fn.join(
            "", ["/aws/ecs/containerinsights/", cluster_name, "/performance"]
        )
        logs.LogRetention(
            self, "Retention", log_group_name=self.log_group_name, retention=retention
        )
