//! What actions have done to a poll, a slots block or a checklist, folded in log order.
//! Approvals live in their own read model (`approvals_view`), so they aren't here.

use crate::model::content::Action;
use crate::model::ids::Principal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BlockState {
    /// Poll option id -> who voted for it. One vote per member; voting again moves it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub votes: BTreeMap<String, Vec<Principal>>,
    /// Slot id -> who picked it. One pick per member; picking again moves it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub picks: BTreeMap<String, Vec<Principal>>,
    /// Checklist item id -> who checked it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub checked: BTreeMap<String, Principal>,
}

impl BlockState {
    pub fn apply(&mut self, actor: &Principal, action: &Action) {
        match action {
            Action::Vote { option_id } => choose(&mut self.votes, actor, option_id),
            Action::PickSlot { slot_id } => choose(&mut self.picks, actor, slot_id),
            Action::Check { item_id } => {
                self.checked.insert(item_id.clone(), actor.clone());
            }
            Action::Uncheck { item_id } => {
                self.checked.remove(item_id);
            }
            Action::Approve | Action::Deny => {}
        }
    }
}

/// Move `actor`'s single choice to `id`.
fn choose(choices: &mut BTreeMap<String, Vec<Principal>>, actor: &Principal, id: &str) {
    for who in choices.values_mut() {
        who.retain(|p| p != actor);
    }
    choices.retain(|_, who| !who.is_empty());
    choices
        .entry(id.to_owned())
        .or_default()
        .push(actor.clone());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ids::{AgentId, PersonId};

    #[test]
    fn votes_move_and_checks_toggle() {
        let ada = Principal::Person(PersonId::new());
        let bot = Principal::Agent(AgentId::new());
        let vote = |id: &str| Action::Vote {
            option_id: id.into(),
        };
        let mut state = BlockState::default();

        state.apply(&ada, &vote("neon"));
        state.apply(&bot, &vote("neon"));
        state.apply(&ada, &vote("rds"));
        assert_eq!(state.votes["neon"], std::slice::from_ref(&bot));
        assert_eq!(state.votes["rds"], std::slice::from_ref(&ada));

        state.apply(&bot, &vote("rds"));
        assert!(
            !state.votes.contains_key("neon"),
            "empty options are dropped"
        );

        state.apply(
            &ada,
            &Action::Check {
                item_id: "milk".into(),
            },
        );
        assert_eq!(state.checked["milk"], ada);
        state.apply(
            &bot,
            &Action::Uncheck {
                item_id: "milk".into(),
            },
        );
        assert!(state.checked.is_empty());

        let json = serde_json::to_value(&state).unwrap();
        assert!(json.get("picks").is_none(), "empty maps are omitted");
    }
}
