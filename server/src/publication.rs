//! Ultimo aggiornamento del publisher del modello C, separato dal trasporto MoQ.

#[derive(Default)]
pub struct PendingPosition {
	latest: Option<(f64, String)>,
	to_send: bool,
}

impl PendingPosition {
	/// t identifica il campionamento, non il movimento: coordinate uguali con un nuovo t
	/// rendono il dato nuovamente inviabile. Copie e campionamenti vecchi non lo sostituiscono.
	pub fn receive(&mut self, t: f64, payload: String) {
		if !t.is_finite() || self.latest.as_ref().is_some_and(|(last, _)| t <= *last) {
			return;
		}
		self.latest = Some((t, payload));
		self.to_send = true;
	}

	pub fn pending(&self) -> Option<&str> {
		self.latest.as_ref().filter(|_| self.to_send).map(|(_, payload)| payload.as_str())
	}

	/// Si chiama solo dopo che il trasporto ha accettato il datagramma, senza attendere ACK.
	pub fn mark_sent(&mut self) {
		self.to_send = false;
	}

	/// Una pubblicazione nuova deve poter inviare il dato corrente nella cella nuova.
	pub fn republish(&mut self) {
		self.to_send = self.latest.is_some();
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::position_entry;

	fn message(x: f64, t: f64) -> String {
		format!("[{}]", position_entry("e0", x, 20.0, t))
	}

	#[test]
	fn no_data_and_already_sent_data_do_not_produce_a_payload() {
		let mut state = PendingPosition::default();
		assert_eq!(state.pending(), None);
		state.receive(1.0, message(10.0, 1.0));
		assert_eq!(state.pending(), Some(r#"[["e0",10,20,1]]"#));
		state.mark_sent();
		assert_eq!(state.pending(), None);
	}

	#[test]
	fn a_new_timestamp_with_the_same_coordinates_is_pending() {
		let mut state = PendingPosition::default();
		state.receive(1.0, message(10.0, 1.0));
		state.mark_sent();
		state.receive(2.0, message(10.0, 2.0));
		assert_eq!(state.pending(), Some(r#"[["e0",10,20,2]]"#));
	}

	#[test]
	fn duplicate_and_old_samples_do_not_set_to_send_again() {
		let mut state = PendingPosition::default();
		state.receive(2.0, message(10.0, 2.0));
		state.mark_sent();
		state.receive(2.0, message(10.0, 2.0));
		state.receive(1.0, message(5.0, 1.0));
		assert_eq!(state.pending(), None);
		state.republish();
		assert_eq!(state.pending(), Some(r#"[["e0",10,20,2]]"#));
	}

	#[test]
	fn newer_samples_replace_an_unsent_sample() {
		let mut state = PendingPosition::default();
		state.receive(1.0, message(10.0, 1.0));
		state.receive(2.0, message(30.0, 2.0));
		assert_eq!(state.pending(), Some(r#"[["e0",30,20,2]]"#));
	}
}
