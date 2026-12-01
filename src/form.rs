//! Typed field validation and branching on the same durable workflow driver.
use std::{
    collections::{BTreeMap, HashMap},
    fmt::Write as _,
    num::IntErrorKind,
};

use serde::{Deserialize, Serialize};

use crate::{
    event::Event,
    model::Screen,
    text::{Text, check_text_length},
    workflow::{Decision, FEEDBACK_CHAR_LIMIT, Status, Workflow, WorkflowError},
};

// i64::MIN needs 19 decimal digits and a sign.
const MAX_I64_BYTES: usize = 20;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Answer {
    Text(String),
    Integer(i64),
    Boolean(bool),
    Choice(String),
}

impl Answer {
    fn with_branch_key<T>(&self, use_key: impl FnOnce(&str) -> T) -> T {
        match self {
            Self::Text(v) | Self::Choice(v) => use_key(v),
            Self::Integer(value) => {
                let mut decimal = [0; MAX_I64_BYTES];
                let mut tail = decimal.as_mut_slice();
                std::io::Write::write_fmt(&mut tail, format_args!("{value}"))
                    .expect("i64 decimal representation fits the buffer");
                let length = MAX_I64_BYTES - tail.len();
                use_key(std::str::from_utf8(&decimal[..length]).expect("decimal digits are ASCII"))
            }
            Self::Boolean(v) => use_key(if *v { "true" } else { "false" }),
        }
    }
}

#[derive(Debug, Clone)]
pub enum FieldType {
    Text {
        min_chars: usize,
        max_chars: usize,
        trim: bool,
    },
    Integer {
        min: i64,
        max: i64,
    },
    Boolean,
    Choice {
        choices: BTreeMap<String, String>,
    },
}

#[derive(Debug, Clone)]
pub enum Next {
    Finish,
    Field(String),
    /// Match the current answer's canonical value; None means finish.
    Branch {
        cases: BTreeMap<String, Option<String>>,
        otherwise: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub struct Field {
    pub id: String,
    pub prompt: Text,
    pub kind: FieldType,
    pub next: Next,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Answers {
    pub current: String,
    pub values: BTreeMap<String, Answer>,
}

pub struct Form {
    id: String,
    first: usize,
    field_ids: Vec<String>,
    fields: Vec<Step>,
    acyclic: bool,
    completed: Text,
}

struct Step {
    prompt: Text,
    feedback_at: usize,
    kind: FieldType,
    next: Route,
}

enum Route {
    Finish,
    Field(usize),
    Branch {
        cases: Vec<(String, Option<usize>)>,
        otherwise: Option<usize>,
        targets: Vec<usize>,
        can_finish: bool,
    },
}

struct SavedVisit {
    field: usize,
    next: Option<usize>,
    mark: usize,
    component: usize,
}

impl SavedVisit {
    const NO_COMPONENT: usize = usize::MAX;
}

impl Step {
    fn render(&self, feedback: Option<&str>) -> Text {
        let Some(feedback) = feedback else {
            return self.prompt.clone();
        };
        let plain = &self.prompt.plain;
        let (prefix, instructions) = plain.split_at(self.feedback_at);
        let mut rendered = String::with_capacity(plain.len() + "\n\n".len() + feedback.len());
        rendered.push_str(prefix);
        rendered.push_str("\n\n");
        rendered.push_str(feedback);
        rendered.push_str(instructions);
        // Every entity ends within the original prefix.
        Text {
            plain: rendered,
            entities: self.prompt.entities.clone(),
        }
    }
}

impl Form {
    pub fn new(
        id: String,
        first: String,
        fields: Vec<Field>,
        completed: Text,
    ) -> Result<Self, WorkflowError> {
        if id.is_empty() || id.len() > 128 {
            return Err(definition("invalid form ID"));
        }
        let mut map = BTreeMap::new();
        for mut field in fields {
            if field.id.is_empty() || field.id.len() > 128 {
                return Err(definition(format!("invalid field ID {:?}", field.id)));
            }
            if map.contains_key(&field.id) {
                return Err(definition(format!("duplicate field ID {:?}", field.id)));
            }
            field
                .prompt
                .validate(3500, false)
                .map_err(|e| definition(format!("field {:?} prompt: {e}", field.id)))?;
            match &field.kind {
                FieldType::Text {
                    min_chars,
                    max_chars,
                    ..
                } if min_chars > max_chars || *max_chars > 4096 => {
                    return Err(definition(format!(
                        "field {:?} has invalid text bounds",
                        field.id
                    )));
                }
                FieldType::Integer { min, max } if min > max => {
                    return Err(definition(format!(
                        "field {:?} has invalid integer bounds",
                        field.id
                    )));
                }
                FieldType::Choice { choices }
                    if choices.is_empty()
                        || choices.len() > 64
                        || choices.iter().any(|(id, label)| {
                            id.len() > 64
                                || id.trim() != id
                                || id.contains(':')
                                || !is_choice_line(id)
                                || label.len() > 128
                                || !is_choice_line(label)
                        }) =>
                {
                    return Err(definition(format!(
                        "field {:?} has invalid choices",
                        field.id
                    )));
                }
                _ => {}
            }
            let feedback_at = field.prompt.plain.len();
            append_instructions(&mut field.prompt.plain, &field.kind);
            // The instructions are NUL-free literal text, appended after all
            // validated spans. Only the total length changes.
            check_text_length(
                &field.prompt.plain,
                4096 - FEEDBACK_CHAR_LIMIT - "\n\n".len(),
                false,
            )
            .map_err(|e| {
                definition(format!(
                    "field {:?} prompt with instructions and feedback: {e}",
                    field.id
                ))
            })?;
            let include_fallback = match &field.next {
                Next::Branch { cases, .. } => {
                    for key in cases.keys() {
                        if !valid_branch_key(&field.kind, key) {
                            return Err(definition(format!(
                                "field {:?} has noncanonical or invalid branch key {key:?}",
                                field.id
                            )));
                        }
                    }
                    has_unmatched_answers(&field.kind, cases.len())
                }
                _ => false,
            };
            map.insert(
                field.id,
                (
                    field.prompt,
                    feedback_at,
                    field.kind,
                    field.next,
                    include_fallback,
                ),
            );
        }
        let (field_ids, steps): (Vec<_>, Vec<_>) = map.into_iter().unzip();
        let Some(first) = field_index(&field_ids, &first) else {
            return Err(definition(format!(
                "initial field {first:?} does not exist"
            )));
        };
        completed
            .validate(4096, false)
            .map_err(|e| definition(format!("completion text: {e}")))?;
        let mut seen = vec![usize::MAX; field_ids.len()];
        let fields: Vec<_> = steps
            .into_iter()
            .enumerate()
            .map(
                |(index, (prompt, feedback_at, kind, next, include_fallback))| {
                    let next =
                        Route::compile(next, include_fallback, &field_ids, index, &mut seen)?;
                    Ok(Step {
                        prompt,
                        feedback_at,
                        kind,
                        next,
                    })
                },
            )
            .collect::<Result<_, WorkflowError>>()?;
        drop(seen);
        let acyclic = validate_routes(first, &field_ids, &fields)?;
        Ok(Self {
            id,
            first,
            field_ids,
            fields,
            acyclic,
            completed,
        })
    }
}

impl Workflow for Form {
    type Data = Answers;
    type Input<'event> = &'event str;
    fn id(&self) -> &str {
        &self.id
    }
    fn initial(&self) -> Result<Answers, WorkflowError> {
        Ok(Answers {
            current: self.field_ids[self.first].clone(),
            values: BTreeMap::new(),
        })
    }
    fn validate_state(&self, answers: &Answers, status: Status) -> Result<(), WorkflowError> {
        if self.validate_answers(answers)? != (status == Status::Complete) {
            return Err(WorkflowError::Data(format!(
                "stored form step {:?} and answers do not match status {status:?}",
                answers.current
            )));
        }
        Ok(())
    }
    fn parse<'event>(&self, event: &'event Event) -> Result<&'event str, String> {
        match event {
            Event::Message {
                text,
                edited: false,
                outgoing: false,
                ..
            } => Ok(text),
            Event::Message {
                edited: true,
                outgoing: false,
                ..
            } => Err("Send a new message to answer this step.".into()),
            _ => Err("Please reply with text.".into()),
        }
    }
    fn advance(&self, data: &mut Answers, input: &str) -> Result<Decision, String> {
        let index = field_index(&self.field_ids, &data.current)
            .ok_or("Stored form step is unavailable.")?;
        let field = &self.fields[index];
        let answer = parse(&field.kind, input)?;
        if let Some(next) = field.next.select(&answer) {
            let previous = std::mem::replace(&mut data.current, self.field_ids[next].clone());
            data.values.insert(previous, answer);
            Ok(Decision::Advance)
        } else {
            data.values.insert(data.current.clone(), answer);
            Ok(Decision::Complete)
        }
    }
    fn screen(
        &self,
        data: &Answers,
        status: Status,
        feedback: Option<&str>,
        _generation: u64,
    ) -> Result<Screen, WorkflowError> {
        let text = match status {
            Status::Complete => self.completed.clone(),
            Status::Cancelled => Text::plain("Form cancelled."),
            Status::TimedOut => Text::plain("This form has expired. Start again to continue."),
            Status::Active => {
                let index = field_index(&self.field_ids, &data.current)
                    .ok_or_else(|| WorkflowError::Data("stored form step is unavailable".into()))?;
                self.fields[index].render(feedback)
            }
        };
        Ok(Screen::text(self.id.clone(), text))
    }
}

impl Form {
    /// Check the saved answers and report whether the current answer finishes the form.
    fn validate_answers(&self, answers: &Answers) -> Result<bool, WorkflowError> {
        let Some(current) = field_index(&self.field_ids, &answers.current) else {
            return Err(WorkflowError::Data(format!(
                "stored form step {:?} is unavailable",
                answers.current
            )));
        };
        // Revisiting a field can overwrite the answer that led down an earlier
        // branch. Only acyclic answers retain the whole path.
        if self.acyclic {
            return self.validate_path(answers, current);
        }
        if answers.values.is_empty() {
            return if current == self.first {
                Ok(false)
            } else {
                Err(self.invalid_path(answers))
            };
        }
        let capacity = answers.values.len().min(self.fields.len());
        let mut visits = Vec::with_capacity(capacity);
        // For a handful of visits, scanning field indexes is cheaper than an
        // extra allocation. Otherwise index only the saved fields.
        let mut positions = (capacity > 8).then(|| HashMap::with_capacity(capacity));
        let first_id = &self.field_ids[self.first];
        for (key, answer) in &answers.values {
            let index = if key == first_id {
                self.first
            } else if key == &answers.current {
                current
            } else {
                field_index(&self.field_ids, key).ok_or_else(|| invalid_answer(key))?
            };
            let field = &self.fields[index];
            if !accepts(&field.kind, answer) {
                return Err(invalid_answer(key));
            }
            let next = field.next.select(answer);
            if index != current && next.is_none() {
                return Err(WorkflowError::Data(format!(
                    "stored answer for noncurrent field {key:?} finishes the form"
                )));
            }
            if let Some(positions) = &mut positions {
                positions.insert(index, visits.len());
            }
            visits.push(SavedVisit {
                field: index,
                next,
                mark: 0,
                component: SavedVisit::NO_COMPONENT,
            });
        }
        let position = |visits: &[SavedVisit], field| match &positions {
            Some(positions) => positions.get(&field).copied(),
            None => visits.iter().position(|visit| visit.field == field),
        };
        // Leaving the first field always records an answer, even on a loop
        // back to itself. Convert the retained exits to visit positions once.
        let first = position(&visits, self.first).ok_or_else(|| self.invalid_path(answers))?;
        let current_visit = position(&visits, current).unwrap_or(visits.len());
        for index in 0..visits.len() {
            if let Some(next) = visits[index].next {
                visits[index].next = Some(if next == current {
                    current_visit
                } else {
                    position(&visits, next).ok_or_else(|| self.invalid_path(answers))?
                });
            }
        }
        // A noncurrent field's last exit must lead to a field visited later.
        // Walk its single successor. A mark from this walk identifies a
        // cycle; a mark from an earlier walk already proves the way to current.
        let complete = visits
            .get(current_visit)
            .is_some_and(|visit| visit.next.is_none());
        let mut covered = usize::from(current_visit < visits.len());
        for start in std::iter::once(first).chain(0..visits.len()) {
            if start == current_visit || visits[start].mark != 0 {
                continue;
            }
            let walk = start + 1;
            let mut index = start;
            loop {
                let visit = &mut visits[index];
                if visit.mark != 0 {
                    if visit.mark == walk {
                        return Err(self.invalid_path(answers));
                    }
                    break;
                }
                visit.mark = walk;
                covered += 1;
                let next = visit.next.expect("a noncurrent answer has a successor");
                if next == current_visit {
                    if start == first
                        && covered == visits.len()
                        && (complete || current_visit == visits.len())
                    {
                        // The saved exits themselves witness a path that
                        // visits every answer. No alternate routes are needed.
                        return Ok(complete);
                    }
                    break;
                }
                index = next;
            }
        }
        if visits.len() > 1 && !one_walk_visits_all(&self.fields, position, &mut visits, first) {
            return Err(self.invalid_path(answers));
        }
        Ok(complete)
    }

    fn validate_path(&self, answers: &Answers, end: usize) -> Result<bool, WorkflowError> {
        let mut current = self.first;
        let mut used = 0;
        loop {
            let id = &self.field_ids[current];
            let answer = answers.values.get(id);
            let next = if let Some(answer) = answer {
                let field = &self.fields[current];
                if !accepts(&field.kind, answer) {
                    return Err(invalid_answer(id));
                }
                used += 1;
                field.next.select(answer)
            } else {
                None
            };
            if current == end {
                if next.is_none() && used == answers.values.len() {
                    return Ok(answer.is_some());
                }
                break;
            }
            let Some(next) = next else {
                break;
            };
            current = next;
        }
        Err(self.invalid_path(answers))
    }

    fn invalid_path(&self, answers: &Answers) -> WorkflowError {
        WorkflowError::Data(format!(
            "stored form step {:?} and answers do not match a path from {:?}",
            answers.current, self.field_ids[self.first]
        ))
    }
}

// A walk can leave a strongly connected component only once. Compute
// components in the graph restricted to answered fields: reaching a field
// via an unanswered intermediary would have left an answer there too.
fn one_walk_visits_all(
    fields: &[Step],
    position: impl Fn(&[SavedVisit], usize) -> Option<usize>,
    visits: &mut [SavedVisit],
    first: usize,
) -> bool {
    for visit in &mut *visits {
        visit.mark = 0;
    }
    // Iterative Tarjan DFS. Each frame keeps its position in the definition's
    // routes and its lowest reachable discovery mark, without copying edges.
    visits[first].mark = 1;
    let mut discovered = 1;
    let mut components = 0;
    let mut members = vec![first];
    let mut pending = vec![(first, 1, fields[visits[first].field].next.targets().iter())];
    while let Some((_, low, routes)) = pending.last_mut() {
        if let Some(&target) = routes.next() {
            let Some(next) = position(visits, target) else {
                continue;
            };
            let visit = &mut visits[next];
            if visit.component != SavedVisit::NO_COMPONENT {
                continue;
            }
            if visit.mark == 0 {
                discovered += 1;
                visit.mark = discovered;
                members.push(next);
                pending.push((next, discovered, fields[visit.field].next.targets().iter()));
            } else {
                *low = (*low).min(visit.mark);
            }
        } else {
            let (index, low, _) = pending.pop().expect("the DFS has a current frame");
            if low == visits[index].mark {
                components += 1;
                while let Some(member) = members.pop() {
                    visits[member].component = index;
                    visits[member].mark = 0;
                    if member == index {
                        break;
                    }
                }
            }
            if let Some((_, parent_low, _)) = pending.last_mut() {
                *parent_low = (*parent_low).min(low);
            }
        }
    }
    if discovered != visits.len() {
        return false;
    }
    // A component can take only one last exit, even if several lead to
    // the same target. Use the cleared marks to store exit destinations
    // (plus one); an unanswered current field is outside these components.
    let outside = visits.len();
    for visit in 0..outside {
        let Some(next) = visits[visit].next else {
            continue;
        };
        let source = visits[visit].component;
        let target = visits.get(next).map_or(outside, |visit| visit.component);
        if source != target {
            if visits[source].mark != 0 {
                return false;
            }
            visits[source].mark = target + 1;
        }
    }
    // Independent reachability is not enough: a saved exit may bypass a
    // component that could only have been visited via a different exit.
    // The contracted graph is acyclic, so following saved exits cannot loop.
    let mut component = visits[first].component;
    let mut traversed = 0;
    loop {
        traversed += 1;
        match visits[component].mark {
            0 => break,
            exit if exit - 1 == outside => break,
            exit => component = exit - 1,
        }
    }
    traversed == components
}

fn invalid_answer(key: &str) -> WorkflowError {
    WorkflowError::Data(format!(
        "stored answer for field {key:?} does not match the definition"
    ))
}

fn is_choice_line(value: &str) -> bool {
    !value.trim().is_empty()
        && !value
            .chars()
            .any(|ch| ch.is_control() || matches!(ch, '\u{2028}' | '\u{2029}'))
}

fn append_instructions(prompt: &mut String, kind: &FieldType) {
    const CHOICE_HINT: &str = "\n\nReply with a choice code:";
    const INTEGER_HINT: &str = "\n\nReply with a whole number from ";
    const BOOLEAN_HINT: &str = "\n\nReply yes or no.";
    const TEXT_HINT: &str = "\n\nReply with ";
    const TRIM_HINT: &str = " Leading and trailing whitespace is ignored.";
    const WHITESPACE_ONLY_HINT: &str = "\n\nReply with whitespace only.";
    const EMPTY_HINT: &str = "\n\nOnly an empty reply is accepted.";
    let instruction_bytes = match kind {
        FieldType::Integer { .. } => INTEGER_HINT.len() + 2 * MAX_I64_BYTES + " to .".len(),
        FieldType::Boolean => BOOLEAN_HINT.len(),
        FieldType::Choice { choices } => {
            CHOICE_HINT.len()
                + choices
                    .iter()
                    .map(|(id, label)| id.len() + label.len() + "\n: ".len())
                    .sum::<usize>()
        }
        FieldType::Text {
            max_chars: 0, trim, ..
        } => {
            if *trim {
                WHITESPACE_ONLY_HINT.len()
            } else {
                EMPTY_HINT.len()
            }
        }
        FieldType::Text { trim, .. } => {
            // The largest bounds have four decimal digits each.
            TEXT_HINT.len()
                + "4095 to 4096 characters.".len()
                + if *trim { TRIM_HINT.len() } else { 0 }
        }
    };
    prompt.reserve_exact(instruction_bytes);
    match kind {
        FieldType::Integer { min, max } => {
            write!(prompt, "{INTEGER_HINT}{min} to {max}.").expect("formatting into String");
        }
        FieldType::Boolean => prompt.push_str(BOOLEAN_HINT),
        FieldType::Choice { choices } => {
            prompt.push_str(CHOICE_HINT);
            for (id, label) in choices {
                write!(prompt, "\n{id}: {label}").expect("formatting into String");
            }
        }
        FieldType::Text {
            max_chars: 0, trim, ..
        } => {
            prompt.push_str(if *trim {
                WHITESPACE_ONLY_HINT
            } else {
                EMPTY_HINT
            });
        }
        FieldType::Text {
            min_chars,
            max_chars,
            trim,
        } => {
            prompt.push_str(TEXT_HINT);
            match (*min_chars, *max_chars) {
                (0, max) => write!(prompt, "at most {max}"),
                (min, max) if min == max => write!(prompt, "exactly {max}"),
                (min, max) => write!(prompt, "{min} to {max}"),
            }
            .expect("formatting into String");
            prompt.push_str(if *max_chars == 1 {
                " character."
            } else {
                " characters."
            });
            if *trim {
                prompt.push_str(TRIM_HINT);
            }
        }
    }
}

fn field_index(ids: &[String], id: &str) -> Option<usize> {
    ids.binary_search_by(|candidate| candidate.as_str().cmp(id))
        .ok()
}

impl Route {
    fn compile(
        next: Next,
        include_fallback: bool,
        ids: &[String],
        source: usize,
        seen: &mut [usize],
    ) -> Result<Self, WorkflowError> {
        let resolve = |target: &str| {
            field_index(ids, target).ok_or_else(|| {
                definition(format!(
                    "field {:?} routes to missing field {target:?}",
                    ids[source]
                ))
            })
        };
        Ok(match next {
            Next::Finish => Self::Finish,
            Next::Field(id) => Self::Field(resolve(&id)?),
            Next::Branch { cases, otherwise } => {
                let mut targets = Vec::new();
                let mut can_finish = false;
                let mut add_edge = |target| match target {
                    Some(target) if seen[target] != source => {
                        seen[target] = source;
                        targets.push(target);
                    }
                    None => can_finish = true,
                    _ => {}
                };
                let mut previous: Option<usize> = None;
                let mut resolve_target = |name: &str| -> Result<usize, WorkflowError> {
                    if let Some(index) = previous
                        && ids[index] == name
                    {
                        return Ok(index);
                    }
                    let index = resolve(name)?;
                    previous = Some(index);
                    Ok(index)
                };
                let mut resolved = Vec::with_capacity(cases.len());
                for (key, target) in cases {
                    let target = target.as_deref().map(&mut resolve_target).transpose()?;
                    add_edge(target);
                    resolved.push((key, target));
                }
                // Validate even a declared fallback the answer domain cannot use.
                let otherwise = otherwise.as_deref().map(resolve_target).transpose()?;
                if include_fallback {
                    add_edge(otherwise);
                }
                Self::Branch {
                    cases: resolved,
                    otherwise,
                    targets,
                    can_finish,
                }
            }
        })
    }

    fn select(&self, answer: &Answer) -> Option<usize> {
        match self {
            Self::Finish => None,
            Self::Field(target) => Some(*target),
            Self::Branch {
                cases, otherwise, ..
            } => answer.with_branch_key(|key| {
                match cases.binary_search_by(|(candidate, _)| candidate.as_str().cmp(key)) {
                    Ok(index) => cases[index].1,
                    Err(_) => *otherwise,
                }
            }),
        }
    }

    fn targets(&self) -> &[usize] {
        match self {
            Self::Finish => &[],
            Self::Field(target) => std::slice::from_ref(target),
            Self::Branch { targets, .. } => targets,
        }
    }

    fn can_finish(&self) -> bool {
        match self {
            Self::Finish => true,
            Self::Field(_) => false,
            Self::Branch { can_finish, .. } => *can_finish,
        }
    }
}

fn validate_routes(first: usize, ids: &[String], fields: &[Step]) -> Result<bool, WorkflowError> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Mark {
        Unseen,
        Open,
        Closed,
    }
    let mut marks = vec![Mark::Unseen; fields.len()];
    marks[first] = Mark::Open;
    let mut pending = vec![(first, fields[first].next.targets().iter())];
    let mut acyclic = true;
    // Mark nodes on DFS entry and exit to distinguish back edges from joins.
    while let Some((source, targets)) = pending.last_mut() {
        if let Some(&next) = targets.next() {
            match marks[next] {
                Mark::Unseen => {
                    marks[next] = Mark::Open;
                    pending.push((next, fields[next].next.targets().iter()));
                }
                Mark::Open => acyclic = false,
                Mark::Closed => {}
            }
        } else {
            marks[*source] = Mark::Closed;
            pending.pop();
        }
    }
    if let Some(index) = marks.iter().position(|mark| *mark == Mark::Unseen) {
        return Err(definition(format!(
            "field {:?} is unreachable from {:?}",
            ids[index], ids[first]
        )));
    }
    // In a finite DAG every route eventually reaches a sink. A field with
    // no reachable destination can only finish, so no reverse graph is needed.
    if acyclic {
        return Ok(true);
    }
    // Pack the reverse adjacency lists into one allocation. Prefix sums
    // give each target's exclusive end; filling backward leaves the starts.
    let mut starts = vec![0; fields.len() + 1];
    for &target in fields.iter().flat_map(|field| field.next.targets()) {
        starts[target] += 1;
    }
    let mut edges = 0;
    for offset in &mut starts {
        edges += *offset;
        *offset = edges;
    }
    let mut predecessors = vec![0; edges];
    for (source, field) in fields.iter().enumerate() {
        for &target in field.next.targets() {
            starts[target] -= 1;
            predecessors[starts[target]] = source;
        }
    }
    marks.fill(Mark::Unseen);
    let mut exits = Vec::new();
    for (index, field) in fields.iter().enumerate() {
        if field.next.can_finish() {
            marks[index] = Mark::Closed;
            exits.push(index);
        }
    }
    while let Some(index) = exits.pop() {
        for &parent in &predecessors[starts[index]..starts[index + 1]] {
            if marks[parent] == Mark::Unseen {
                marks[parent] = Mark::Closed;
                exits.push(parent);
            }
        }
    }
    if let Some(index) = marks.iter().position(|mark| *mark == Mark::Unseen) {
        return Err(definition(format!(
            "field {:?} has no route to completion",
            ids[index]
        )));
    }
    Ok(false)
}

fn has_unmatched_answers(kind: &FieldType, cases: usize) -> bool {
    match kind {
        FieldType::Boolean => cases < 2,
        FieldType::Choice { choices } => cases < choices.len(),
        FieldType::Integer { min, max } => i128::from(*max) - i128::from(*min) + 1 > cases as i128,
        FieldType::Text {
            min_chars,
            max_chars,
            trim,
        } => {
            // The Unicode scalar domain excludes the surrogate code points.
            const SCALARS: usize = char::MAX as usize + 1 - 0x800;
            // For length n >= 2 only the two ends are restricted by trim;
            // length 1 has one end choice and length 0 has one empty string.
            let exceeds = |edge: usize| {
                let mut remaining = cases;
                let mut interiors = SCALARS.checked_pow(min_chars.saturating_sub(2) as u32);
                for len in *min_chars..=*max_chars {
                    let at_len = match len {
                        0 => Some(1),
                        1 => Some(edge),
                        _ => interiors.and_then(|n| edge.checked_mul(edge)?.checked_mul(n)),
                    };
                    let Some(left) = at_len.and_then(|n| remaining.checked_sub(n)) else {
                        // An overflowing count also exceeds the case budget.
                        return true;
                    };
                    remaining = left;
                    if len >= 2 {
                        interiors = interiors.and_then(|n| n.checked_mul(SCALARS));
                    }
                }
                false
            };
            if !trim || *max_chars == 0 {
                return exceeds(SCALARS);
            }
            // Count the shortest UTF-8 scalars at compile time using the
            // same whitespace rule as trim. Large case sets count only the tail.
            const LONG_START: char = '\u{800}';
            const SHORT_ENDS: usize = {
                let mut code = 0;
                let mut count = 0;
                while code < LONG_START as u32 {
                    if !char::from_u32(code).unwrap().is_whitespace() {
                        count += 1;
                    }
                    code += 1;
                }
                count
            };
            exceeds(SHORT_ENDS)
                || exceeds(
                    SHORT_ENDS
                        + (LONG_START..=char::MAX)
                            .filter(|ch| !ch.is_whitespace())
                            .take(cases.saturating_sub(SHORT_ENDS).saturating_add(1))
                            .count(),
                )
        }
    }
}

fn valid_branch_key(kind: &FieldType, key: &str) -> bool {
    match kind {
        FieldType::Text {
            min_chars,
            max_chars,
            trim,
        } => canonical_text(key, *min_chars, *max_chars, *trim),
        // Choice IDs have already been checked to be in canonical form.
        FieldType::Choice { choices } => choices.contains_key(key),
        FieldType::Integer { .. } | FieldType::Boolean => {
            parse(kind, key).is_ok_and(|value| value.with_branch_key(|canonical| canonical == key))
        }
    }
}

fn accepts(kind: &FieldType, answer: &Answer) -> bool {
    match (kind, answer) {
        (
            FieldType::Text {
                min_chars,
                max_chars,
                trim,
            },
            Answer::Text(text),
        ) => canonical_text(text, *min_chars, *max_chars, *trim),
        (FieldType::Integer { min, max }, Answer::Integer(value)) => (*min..=*max).contains(value),
        (FieldType::Boolean, Answer::Boolean(_)) => true,
        (FieldType::Choice { choices }, Answer::Choice(id)) => choices.contains_key(id),
        _ => false,
    }
}

fn canonical_text(text: &str, min: usize, max: usize, trim: bool) -> bool {
    (!trim || text.trim().len() == text.len()) && text_in_bounds(text, min, max)
}

fn text_in_bounds(text: &str, min: usize, max: usize) -> bool {
    // Each Unicode scalar occupies one to four UTF-8 bytes.
    let bytes = text.len();
    let fewest = bytes.div_ceil(char::MAX_LEN_UTF8);
    bytes >= min
        && fewest <= max
        && (fewest >= min && bytes <= max || (min..=max).contains(&text.chars().count()))
}

fn parse(kind: &FieldType, input: &str) -> Result<Answer, &'static str> {
    match kind {
        FieldType::Text {
            min_chars,
            max_chars,
            trim,
        } => {
            let input = if *trim { input.trim() } else { input };
            if !text_in_bounds(input, *min_chars, *max_chars) {
                return Err("That reply is outside the allowed length.");
            }
            Ok(Answer::Text(input.to_owned()))
        }
        FieldType::Integer { min, max } => {
            const OUT_OF_RANGE: &str = "That number is outside the allowed range.";
            let input = input.trim();
            match input.parse::<i64>() {
                Ok(value) if (*min..=*max).contains(&value) => Ok(Answer::Integer(value)),
                Ok(_) => Err(OUT_OF_RANGE),
                Err(error) => {
                    // An overflowing prefix can hide non-digits later in the reply.
                    let overflow = matches!(
                        error.kind(),
                        IntErrorKind::PosOverflow | IntErrorKind::NegOverflow
                    );
                    if overflow
                        && input
                            .strip_prefix(['+', '-'])
                            .unwrap_or(input)
                            .bytes()
                            .all(|byte| byte.is_ascii_digit())
                    {
                        Err(OUT_OF_RANGE)
                    } else {
                        Err("That reply is not a whole number.")
                    }
                }
            }
        }
        FieldType::Boolean => {
            let input = input.trim();
            if input.eq_ignore_ascii_case("yes") || input.eq_ignore_ascii_case("true") {
                Ok(Answer::Boolean(true))
            } else if input.eq_ignore_ascii_case("no") || input.eq_ignore_ascii_case("false") {
                Ok(Answer::Boolean(false))
            } else {
                Err("That reply was not recognized.")
            }
        }
        FieldType::Choice { choices } => choices
            .get_key_value(input.trim())
            .map(|(id, _)| Answer::Choice(id.clone()))
            .ok_or("That choice code is not listed."),
    }
}

fn definition(message: impl Into<String>) -> WorkflowError {
    WorkflowError::Definition(message.into())
}
