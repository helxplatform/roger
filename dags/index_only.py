"""DAG which only runs the Dug ES indexing steps.

Wipes every Elasticsearch index, then re-indexes them from annotate_and_index
outputs already present in the runtime repo on the configured branch -- e.g.
after merging the dev runtime branch into prod. No annotate or crawl is
re-run; inputs are pulled by explicit path from the runtime repo.

The wipe is what makes ES mirror the branch: Dug skips concepts that already
exist and merges into existing variable/study/section docs, so without it ids
and search terms removed upstream would survive every re-index.
"""

import os

from airflow.models import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from roger.tasks import (default_args, create_index_only_taskgroup,
                         create_es_wipe_task)

with DAG(
        dag_id='index_only',
        default_args=default_args,
        max_active_runs=1,
        params={
            # re-index everything present on the branch; not a diff
            "incremental": False,
        },
) as dag:
    init = EmptyOperator(task_id="init", dag=dag)
    finish = EmptyOperator(task_id="finish", dag=dag,
                           trigger_rule="none_failed")

    from roger import pipelines
    from roger.config import config
    envspec = os.getenv("ROGER_DUG__INPUTS_DATA__SETS", "topmed:v2.0")
    data_sets = envspec.split(",")
    pipeline_names = {x.split(':')[0]: x.split(':')[1] for x in data_sets}
    pipeline_classes = list(pipelines.get_pipeline_classes(pipeline_names))

    if pipeline_classes:
        # one global wipe (same task annotate_and_index uses) before any
        # dataset indexes; between them index_variables and index_concepts
        # repopulate all five indexes
        wipe_es = create_es_wipe_task(dag, pipeline_classes[0], config)
        init >> wipe_es
        for pipeline_class in pipeline_classes:
            wipe_es >> create_index_only_taskgroup(dag, pipeline_class,
                                                   config) >> finish
    else:
        init >> finish

if __name__ == "__main__":
    dag.test()
