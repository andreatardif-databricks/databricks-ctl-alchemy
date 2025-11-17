# Alchemy

Databricks project that uses [Databricks Asset Bundles (DABs)](https://docs.databricks.com/aws/en/dev-tools/bundles).

To setup your local development environment, follow the [setup instructions](docs/setup-databricks-developer.md). 

# Databricks Asset Bundles


_Databricks Asset Bundles_, also known simply as bundles, enable you to programmatically validate, deploy, and run the projects you are working on in Databricks via the [Databricks CLI](https://github.com/databricks/cli).  A bundle is a collection of one or more related files that contain:

* Any local artifacts (such as source code) to deploy to a remote Databricks workspace prior to running any related Databricks workflows.

* The declarations and settings for the Databricks jobs, Delta Live Tables pipelines, or [MLOps Stacks](https://github.com/databricks/mlops-stack) that act upon the artifacts that were deployed into the workspace.

For more information on bundles, please see the following pages in Databricks documentation:

#### Tutorials
* [Bundle development tasks](https://docs.databricks.com/dev-tools/bundles/work-tasks.html)
* [How to use Bundles with Databricks Workflows (aka Jobs)](https://docs.databricks.com/workflows/jobs/how-to/use-bundles-with-jobs.html)
* [Automate a DLT pipeline with DABs](https://docs.databricks.com/delta-live-tables/tutorial-bundles.html)
* [Run A CI/CD process with DABs and GitHub Actions](https://docs.databricks.com/dev-tools/bundles/ci-cd.html)

#### Reference 
* [bundle settings reference](https://docs.databricks.com/dev-tools/bundles/settings.html)
* [bundle command group reference](https://docs.databricks.com/dev-tools/cli/bundle-commands.html)

#### Steps to Setup 


1. Install the Databricks CLI from https://docs.databricks.com/dev-tools/cli/databricks-cli.html

2. Authenticate to your Databricks workspace, if you have not done so already:
    ```
    $ databricks auth login --host <workspace-url> (if it is first time authentication)

    (from next time on)
    $ databricks auth login -p <profile-name>
    ```

3. To deploy a development copy of this project, type:
    ```
    $ databricks bundle deploy --target dev --p <profile-name> --include src/env/<target>.yml

    ```
    (Note that "dev" is the default target, so the `--target` parameter
    is optional here.)

    This deploys everything that's defined for this project.
    For example, the default template would deploy a job called
    `[${bundle.target}] Awesome Spark Job` to your workspace.
    You can find that job by opening your workpace and clicking on **Workflows**.


4 . To run a job or pipeline, use the "run" command:
   ```
   $ databricks bundle run
   ```
