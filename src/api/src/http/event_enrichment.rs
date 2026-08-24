//! Set-based Tenant-local decoration around the pure Event normalizer.

use std::collections::{BTreeSet, HashMap};

use tickr_migrations::event_repository::{
    EventDecorationBatch, EventProjectionRow, EventTaskDecoration, EventWorkflowDecoration,
};
use uuid::Uuid;

use super::event_normalization::{
    entity_code, normalize_event, EventEntityKind, EventNormalizationError, EventReference,
    EventSubject, NormalizedEvent,
};

pub(crate) fn normalized_rows(
    rows: &[EventProjectionRow],
) -> Result<Vec<NormalizedEvent>, EventNormalizationError> {
    rows.iter()
        .map(|row| normalize_event(&row.event_type, &row.payload))
        .collect()
}

pub(crate) fn decoration_ids(events: &[NormalizedEvent]) -> (Vec<Uuid>, Vec<Uuid>) {
    let mut workflow_instances = BTreeSet::new();
    let mut task_instances = BTreeSet::new();
    for event in events {
        for entity in
            event
                .subject
                .iter()
                .map(|subject| (subject.kind, subject.id, subject.workflow_instance_id))
                .chain(event.references.iter().map(|reference| {
                    (reference.kind, reference.id, reference.workflow_instance_id)
                }))
        {
            match entity.0 {
                EventEntityKind::WorkflowInstance => {
                    workflow_instances.insert(entity.1);
                }
                EventEntityKind::TaskInstance => {
                    task_instances.insert(entity.1);
                }
                _ => {}
            }
            if let Some(workflow_instance_id) = entity.2 {
                workflow_instances.insert(workflow_instance_id);
            }
        }
    }
    (
        workflow_instances.into_iter().collect(),
        task_instances.into_iter().collect(),
    )
}

pub(crate) fn enrich_events(events: &mut [NormalizedEvent], batch: &EventDecorationBatch) {
    let workflows = batch
        .workflow_instances
        .iter()
        .map(|item| (item.workflow_instance_id, item))
        .collect::<HashMap<_, _>>();
    let tasks = batch
        .task_instances
        .iter()
        .map(|item| (item.task_instance_id, item))
        .collect::<HashMap<_, _>>();
    for event in events {
        enrich_event(event, &workflows, &tasks);
    }
}

fn enrich_event<'a>(
    event: &mut NormalizedEvent,
    workflows: &HashMap<Uuid, &'a EventWorkflowDecoration>,
    tasks: &HashMap<Uuid, &'a EventTaskDecoration>,
) {
    let task_context = event
        .subject
        .as_ref()
        .filter(|subject| subject.kind == EventEntityKind::TaskInstance)
        .and_then(|subject| tasks.get(&subject.id).copied());
    let workflow_instance_id = event
        .subject
        .as_ref()
        .and_then(|subject| {
            (subject.kind == EventEntityKind::WorkflowInstance)
                .then_some(subject.id)
                .or(subject.workflow_instance_id)
        })
        .or_else(|| {
            event.references.iter().find_map(|reference| {
                (reference.kind == EventEntityKind::WorkflowInstance)
                    .then_some(reference.id)
                    .or(reference.workflow_instance_id)
            })
        })
        .or_else(|| task_context.map(|context| context.workflow_instance_id));
    let workflow_context = workflow_instance_id
        .and_then(|id| workflows.get(&id).copied())
        .or_else(|| {
            task_context.and_then(|task| workflows.get(&task.workflow_instance_id).copied())
        });

    if let Some(subject) = event.subject.as_mut() {
        decorate_subject(subject, workflow_context, task_context);
    }
    for reference in &mut event.references {
        decorate_reference(reference, workflow_context, task_context);
    }

    if let Some(task) = task_context {
        add_reference(
            &mut event.references,
            EventReference {
                kind: EventEntityKind::WorkflowInstance,
                id: task.workflow_instance_id,
                code: entity_code(EventEntityKind::WorkflowInstance, task.workflow_instance_id),
                name: task.workflow_instance_name.clone(),
                workflow_id: Some(task.workflow_id),
                workflow_instance_id: None,
            },
        );
    }
    if let Some(workflow) = workflow_context {
        add_reference(
            &mut event.references,
            EventReference {
                kind: EventEntityKind::Workflow,
                id: workflow.workflow_id,
                code: None,
                name: workflow.workflow_name.clone(),
                workflow_id: None,
                workflow_instance_id: None,
            },
        );
    }
}

fn decorate_subject(
    subject: &mut EventSubject,
    workflow: Option<&EventWorkflowDecoration>,
    task: Option<&EventTaskDecoration>,
) {
    match subject.kind {
        EventEntityKind::TaskInstance => {
            if let Some(task) = task.filter(|task| task.task_instance_id == subject.id) {
                subject.name = subject
                    .name
                    .take()
                    .or_else(|| task.task_instance_name.clone());
                subject.workflow_id = Some(task.workflow_id);
                subject.workflow_instance_id = Some(task.workflow_instance_id);
            }
        }
        EventEntityKind::WorkflowInstance => {
            if let Some(workflow) =
                workflow.filter(|workflow| workflow.workflow_instance_id == subject.id)
            {
                subject.name = subject
                    .name
                    .take()
                    .or_else(|| workflow.workflow_instance_name.clone());
                subject.workflow_id = Some(workflow.workflow_id);
            } else if let Some(task) = task.filter(|task| task.workflow_instance_id == subject.id) {
                subject.name = subject
                    .name
                    .take()
                    .or_else(|| task.workflow_instance_name.clone());
                subject.workflow_id = Some(task.workflow_id);
            }
        }
        EventEntityKind::Task => {
            if let Some(task) = task.filter(|task| task.task_id == subject.id) {
                subject.name = subject
                    .name
                    .take()
                    .or_else(|| task.task_instance_name.clone());
                subject.workflow_id = Some(task.workflow_id);
                subject.workflow_instance_id = Some(task.workflow_instance_id);
            }
            if let Some(workflow) = workflow {
                subject.name = subject
                    .name
                    .take()
                    .or_else(|| workflow.task_names.get(&subject.id).cloned());
                subject.workflow_id = Some(workflow.workflow_id);
                subject.workflow_instance_id = Some(workflow.workflow_instance_id);
            }
        }
        EventEntityKind::Workflow => {
            if let Some(workflow) = workflow.filter(|workflow| workflow.workflow_id == subject.id) {
                subject.name = subject
                    .name
                    .take()
                    .or_else(|| workflow.workflow_name.clone());
            }
        }
        _ => {}
    }
}

fn decorate_reference(
    reference: &mut EventReference,
    workflow: Option<&EventWorkflowDecoration>,
    task: Option<&EventTaskDecoration>,
) {
    let mut subject = EventSubject {
        kind: reference.kind,
        id: reference.id,
        code: reference.code.take(),
        name: reference.name.take(),
        workflow_id: reference.workflow_id,
        workflow_instance_id: reference.workflow_instance_id,
    };
    decorate_subject(&mut subject, workflow, task);
    reference.code = subject.code;
    reference.name = subject.name;
    reference.workflow_id = subject.workflow_id;
    reference.workflow_instance_id = subject.workflow_instance_id;
}

fn add_reference(references: &mut Vec<EventReference>, reference: EventReference) {
    if let Some(existing) = references
        .iter_mut()
        .find(|existing| existing.kind == reference.kind && existing.id == reference.id)
    {
        existing.name = existing.name.take().or(reference.name);
        existing.code = existing.code.take().or(reference.code);
        existing.workflow_id = existing.workflow_id.or(reference.workflow_id);
        existing.workflow_instance_id = existing
            .workflow_instance_id
            .or(reference.workflow_instance_id);
    } else {
        references.push(reference);
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn id(value: u128) -> Uuid {
        Uuid::from_u128(value)
    }

    fn payload(event_type: &str, fields: serde_json::Value) -> serde_json::Value {
        json!({ event_type: fields })
    }

    #[test]
    fn embedded_name_precedes_archive_and_archive_precedes_exact_definition() {
        let wi = id(1);
        let workflow = id(2);
        let ti = id(3);
        let task_id = id(4);
        let mut normalized = normalize_event(
            "CreateWorkflowInstance",
            &payload(
                "CreateWorkflowInstance",
                json!({
                    "workflow_id": workflow, "scheduled_at": null, "triggered_by": "Cron",
                    "name": "payload name", "provided_instance_id": wi, "replay_seed": null
                }),
            ),
        )
        .unwrap();
        let batch = EventDecorationBatch {
            workflow_instances: vec![EventWorkflowDecoration {
                workflow_instance_id: wi,
                workflow_id: workflow,
                workflow_version: 7,
                workflow_instance_name: Some("archive name".into()),
                workflow_name: Some("version seven".into()),
                task_names: HashMap::from([(task_id, "definition task".into())]),
            }],
            task_instances: vec![EventTaskDecoration {
                task_instance_id: ti,
                workflow_instance_id: wi,
                workflow_id: workflow,
                task_id,
                task_instance_name: Some("archive task".into()),
                workflow_instance_name: Some("archive name".into()),
            }],
            query_count: 2,
        };
        enrich_events(std::slice::from_mut(&mut normalized), &batch);
        assert_eq!(
            normalized.subject.unwrap().name.as_deref(),
            Some("payload name")
        );
    }

    #[test]
    fn archive_task_name_precedes_exact_definition_and_missing_archive_falls_back_to_definition() {
        let ti = id(10);
        let wi = id(11);
        let workflow = id(12);
        let task_id = id(13);
        let raw = payload(
            "TaskDelivered",
            json!({
                "task_instance_id": ti,
                "workflow_instance_id": wi,
                "task_id": task_id
            }),
        );
        let batch = |task_instance_name| EventDecorationBatch {
            workflow_instances: vec![EventWorkflowDecoration {
                workflow_instance_id: wi,
                workflow_id: workflow,
                workflow_version: 7,
                workflow_instance_name: Some("archived run".into()),
                workflow_name: Some("version seven".into()),
                task_names: HashMap::from([(task_id, "definition task".into())]),
            }],
            task_instances: vec![EventTaskDecoration {
                task_instance_id: ti,
                workflow_instance_id: wi,
                workflow_id: workflow,
                task_id,
                task_instance_name,
                workflow_instance_name: Some("archived run".into()),
            }],
            query_count: 2,
        };

        let mut archived = normalize_event("TaskDelivered", &raw).unwrap();
        enrich_events(
            std::slice::from_mut(&mut archived),
            &batch(Some("archived task".into())),
        );
        assert_eq!(
            archived.subject.as_ref().unwrap().name.as_deref(),
            Some("archived task")
        );
        assert_eq!(
            archived
                .references
                .iter()
                .find(|reference| reference.kind == EventEntityKind::Task)
                .and_then(|reference| reference.name.as_deref()),
            Some("archived task")
        );

        let mut definition_only = normalize_event("TaskDelivered", &raw).unwrap();
        enrich_events(std::slice::from_mut(&mut definition_only), &batch(None));
        assert_eq!(
            definition_only.subject.as_ref().unwrap().name,
            None,
            "a definition Task name must not be relabelled as a Task-instance name"
        );
        assert_eq!(
            definition_only
                .references
                .iter()
                .find(|reference| reference.kind == EventEntityKind::Task)
                .and_then(|reference| reference.name.as_deref()),
            Some("definition task")
        );
    }

    #[test]
    fn page_decoration_identity_sets_are_deduplicated() {
        let task_instance_id = id(20);
        let workflow_instance_id = id(21);
        let raw = payload(
            "TaskDelivered",
            json!({
                "task_instance_id": task_instance_id,
                "workflow_instance_id": workflow_instance_id,
                "task_id": id(22)
            }),
        );
        let normalized = normalize_event("TaskDelivered", &raw).unwrap();
        let (workflows, tasks) = decoration_ids(&[normalized.clone(), normalized]);
        assert_eq!(workflows, vec![workflow_instance_id]);
        assert_eq!(tasks, vec![task_instance_id]);
    }
}
