# FlowThrough plan job (bundle)

One job, `flowthrough-plan`: the FlowThrough run notebook
([notebooks/flowthrough_run.py](../notebooks/flowthrough_run.py)) from this repo on GitHub (`git_source`, branch
`main`), serverless, run as the deployer. Its parameters: `catalog` and `schema` (the run reads
`/Volumes/<catalog>/<schema>/flowthrough/flowthrough.yaml`), `action` (`plan`) and `ref` (where lfc-log-silver is
installed from); `yaml_path` and `yaml` override the file.

```bash
cd skills/lfc-log-silver/bundle
databricks bundle deploy -p <profile> [--var run_git_branch=<branch>]
databricks bundle run flowthrough_plan -p <profile> --params catalog=<catalog>,schema=<schema>
```

In the UI: Jobs & Pipelines → `flowthrough-plan` → **Run now with different parameters** → `catalog`, `schema` → Run.

Permissions: `users` get CAN_MANAGE_RUN, so anyone in the workspace can start a run and read its output. That fits
a demo workspace. The run uses the deployer's grants, though, so a run started by one user can read sources and
catalogs only the deployer may read (read-only: plan creates nothing on the source; with a missing file it makes the
schema and its volume). On a shared workspace, give CAN_MANAGE_RUN to a group of the people who plan setups instead.

The [ft-config app](../../../apps/flowthrough-config/README.md)'s bundle includes the same job definition
([resources/flowthrough_plan.yml](resources/flowthrough_plan.yml)) as `ft-config-plan`, plus its own service principal.
