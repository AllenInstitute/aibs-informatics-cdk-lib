import json
import re
from pathlib import Path
from typing import Any

from aibs_informatics_core.env import EnvBase, EnvType
from aws_cdk import pipelines
from aws_cdk.assertions import Template

import aibs_informatics_cdk_lib.cicd.pipeline as pipeline_package
from aibs_informatics_cdk_lib.cicd.pipeline.base import BasePipelineStack
from aibs_informatics_cdk_lib.project.config import (
    CodePipelineBuildConfig,
    CodePipelineNotificationsConfig,
    CodePipelineReleaseConfig,
    CodePipelineSourceConfig,
    Env,
    GlobalConfig,
    PipelineConfig,
    ProjectConfig,
    StageConfig,
)
from test.aibs_informatics_cdk_lib.base import CdkBaseTest

RELEASE_STEP_BRANCH_VAR = "CICD_RELEASE_TARGET_BRANCH"
RELEASE_SCRIPT = Path(pipeline_package.__file__).parent / "scripts" / "cicd-release.sh"


def _release_script_inputs() -> set[str]:
    """Returns the CICD_RELEASE_* variables the release script reads but never assigns."""
    lines = RELEASE_SCRIPT.read_text().splitlines()
    code = "\n".join(line for line in lines if not line.lstrip().startswith("#"))
    referenced = set(re.findall(r"\$\{?(CICD_RELEASE_\w+)", code))
    assigned = set(
        re.findall(r"^\s*(?:export\s+|local\s+)?(CICD_RELEASE_\w+)=", code, re.MULTILINE)
    )
    return referenced - assigned


class _PipelineStack(BasePipelineStack[StageConfig, GlobalConfig]):
    def initialize_pipeline(self) -> pipelines.CodePipeline:
        return pipelines.CodePipeline(
            self,
            "Pipeline",
            synth=pipelines.ShellStep(
                "Synth",
                input=self.get_pipeline_source(self.pipeline_config.source),
                commands=["cdk synth"],
            ),
        )


def _project_config(
    stage_promotions: dict[EnvType, EnvType],
    default_release: dict[str, Any] | None = None,
    release_overrides: dict[EnvType, dict[str, Any]] | None = None,
) -> ProjectConfig:
    """Builds a dev/prod project config.

    `default_release` sets `default_config.pipeline.release`, which is left unset when None.
    `release_overrides` sets `pipeline.release` in a stage's `default_config_overrides`.
    """
    overrides: dict[EnvType, dict[str, Any]] = {
        EnvType.DEV: {},
        EnvType.PROD: {"env": {"env_type": "prod"}, "pipeline": {"source": {"branch": "main"}}},
    }
    for env_type, release in (release_overrides or {}).items():
        overrides[env_type].setdefault("pipeline", {})["release"] = release
    pipeline_config = PipelineConfig(
        enable=True,
        build=CodePipelineBuildConfig(
            ssh_key_secret_name="ssh-key",
            docker_hub_credentials_secret_name="docker-hub",
        ),
        source=CodePipelineSourceConfig(
            repository="AllenInstitute/example-repo",
            branch="dev",
            codestar_connection="2d4b8e0e-e3c0-4909-aaa1-50c935acd6ec",
            oauth_secret_name="github-token",
        ),
        notifications=CodePipelineNotificationsConfig(slack_channel_configuration_arn=None),
    )
    if default_release is not None:
        pipeline_config.release = CodePipelineReleaseConfig(**default_release)
    return ProjectConfig(
        global_config=GlobalConfig(pipeline_name="test", stage_promotions=stage_promotions),
        default_config=StageConfig(
            env=Env(env_type=EnvType.DEV, account="123456789012", region="us-west-2"),
            pipeline=pipeline_config,
        ),
        default_config_overrides=overrides,
    )


class BasePipelineStackPromotionTests(CdkBaseTest):
    def setUp(self) -> None:
        super().setUp()
        self.env_base = EnvBase.from_type_and_label(EnvType.DEV, "test")

    def synth(
        self,
        stage_promotions: dict[EnvType, EnvType] | None = None,
        default_release: dict[str, Any] | None = None,
        release_overrides: dict[EnvType, dict[str, Any]] | None = None,
    ) -> Template:
        if stage_promotions is None:
            stage_promotions = {EnvType.DEV: EnvType.PROD}
        config = _project_config(stage_promotions, default_release, release_overrides)
        stack = _PipelineStack(self.app, "pipeline-stack", self.env_base, config)
        return self.get_template(stack)

    def find_release_project(self, template: Template) -> tuple[str, dict[str, Any]]:
        """Returns the release CodeBuild project's logical ID and parsed buildspec."""
        matches = []
        for logical_id, resource in template.find_resources("AWS::CodeBuild::Project").items():
            buildspec = json.loads(resource["Properties"]["Source"]["BuildSpec"])
            if RELEASE_STEP_BRANCH_VAR in buildspec.get("env", {}).get("variables", {}):
                matches.append((logical_id, buildspec))
        self.assertEqual(len(matches), 1)
        return matches[0]

    def release_env_variables(self, template: Template) -> dict[str, str]:
        return self.find_release_project(template)[1]["env"]["variables"]

    def release_role_statements(self, template: Template) -> list[dict[str, Any]]:
        logical_id, _ = self.find_release_project(template)
        project = template.find_resources("AWS::CodeBuild::Project")[logical_id]
        role_id = project["Properties"]["ServiceRole"]["Fn::GetAtt"][0]
        return [
            statement
            for policy in template.find_resources("AWS::IAM::Policy").values()
            if {"Ref": role_id} in policy["Properties"]["Roles"]
            for statement in policy["Properties"]["PolicyDocument"]["Statement"]
        ]

    def release_role_actions(self, template: Template) -> set[str]:
        actions: set[str] = set()
        for statement in self.release_role_statements(template):
            action = statement["Action"]
            actions.update([action] if isinstance(action, str) else action)
        return actions

    def test__release_step__env_variables_are_plain_strings(self):
        variables = self.release_env_variables(
            self.synth(
                release_overrides={
                    EnvType.PROD: {"checklist": ["Notified on-call", "Confirmed rollback plan"]}
                }
            )
        )

        self.assertEqual(variables["CICD_RELEASE_SOURCE_ENV_TYPE"], "dev")
        self.assertEqual(variables["CICD_RELEASE_TARGET_ENV_TYPE"], "prod")
        self.assertEqual(variables["CICD_RELEASE_TARGET_BRANCH"], "main")
        self.assertEqual(variables["CICD_RELEASE_REPOSITORY"], "AllenInstitute/example-repo")
        self.assertEqual(
            variables["CICD_RELEASE_CHECKLIST"], "Notified on-call\nConfirmed rollback plan"
        )

    def test__release_step__no_release_config__empty_values(self):
        variables = self.release_env_variables(self.synth())

        self.assertEqual(variables["CICD_RELEASE_REVIEWER"], "")
        self.assertEqual(variables["CICD_RELEASE_CHECKLIST"], "")
        self.assertEqual(variables["CICD_RELEASE_LLM_MODEL_ID"], "")

    def test__release_step__no_llm_model_id__no_bedrock_access(self):
        template = self.synth(default_release={"reviewers": ["AllenInstitute/team"]})

        self.assertNotIn("bedrock:InvokeModel", self.release_role_actions(template))

    def test__release_step__llm_model_id_set__grants_bedrock_and_sets_model_id(self):
        template = self.synth(
            release_overrides={EnvType.PROD: {"llm_model_id": "us.anthropic.test-model"}}
        )

        self.assertIn("bedrock:InvokeModel", self.release_role_actions(template))
        variables = self.release_env_variables(template)
        self.assertEqual(variables["CICD_RELEASE_LLM_MODEL_ID"], "us.anthropic.test-model")

    def test__release_step__llm_model_id_set__allows_foundation_models_in_any_region(self):
        template = self.synth(
            release_overrides={EnvType.PROD: {"llm_model_id": "us.anthropic.test-model"}}
        )
        bedrock_statements = [
            statement
            for statement in self.release_role_statements(template)
            if statement["Action"] == "bedrock:InvokeModel"
        ]

        self.assertEqual(len(bedrock_statements), 1)
        self.assertIn("arn:aws:bedrock:*::foundation-model/*", bedrock_statements[0]["Resource"])

    def test__release_step__target_override_replaces_default_reviewers(self):
        variables = self.release_env_variables(
            self.synth(
                default_release={"reviewers": ["AllenInstitute/default-team"]},
                release_overrides={
                    EnvType.PROD: {"reviewers": ["AllenInstitute/oncall", "someone"]}
                },
            )
        )

        self.assertEqual(variables["CICD_RELEASE_REVIEWER"], "AllenInstitute/oncall,someone")

    def test__release_step__target_inherits_default_release_config(self):
        variables = self.release_env_variables(
            self.synth(
                default_release={"reviewers": ["AllenInstitute/default-team"], "checklist": ["x"]}
            )
        )

        self.assertEqual(variables["CICD_RELEASE_REVIEWER"], "AllenInstitute/default-team")
        self.assertEqual(variables["CICD_RELEASE_CHECKLIST"], "x")

    def test__release_step__reads_target_stage_not_source_stage(self):
        variables = self.release_env_variables(
            self.synth(release_overrides={EnvType.DEV: {"reviewers": ["AllenInstitute/dev-only"]}})
        )

        self.assertEqual(variables["CICD_RELEASE_REVIEWER"], "")

    def test__release_script__inputs_match_buildspec_variables(self):
        # The script runs with `set -u`, so every input it reads must always be set.
        variables = self.release_env_variables(self.synth())

        self.assertEqual(_release_script_inputs(), set(variables))

    def test__release_step__absent_when_env_not_in_stage_promotions(self):
        template = self.synth(stage_promotions={EnvType.TEST: EnvType.PROD})

        for resource in template.find_resources("AWS::CodeBuild::Project").values():
            self.assertNotIn("CICD_RELEASE_", resource["Properties"]["Source"]["BuildSpec"])
        self.assertNotIn("CreateReleasePullRequest", json.dumps(template.to_json()))
