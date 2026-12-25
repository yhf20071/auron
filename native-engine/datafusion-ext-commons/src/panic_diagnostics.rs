// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Panic diagnostics helpers.
//!
//! `std::panic::catch_unwind` (and `FutureExt::catch_unwind`) only expose the panic
//! payload, i.e. usually just the panic message. The source location and the backtrace
//! are lost, which makes it very hard to locate the real failure site when a panic is
//! wrapped several times while propagating out of the native engine.
//!
//! This module installs a global panic hook that records the panic message, the panic
//! [`Location`](std::panic::Location) and a captured [`Backtrace`] into a thread-local
//! slot. Panic boundaries can then call [`take_last_panic_for`] to enrich their error
//! message with the real failure site.

use std::{backtrace::Backtrace, cell::RefCell, fmt, sync::Once};

thread_local! {
    /// Diagnostics of the most recent panic observed on the current thread.
    static LAST_PANIC: RefCell<Option<PanicDiagnostics>> = const { RefCell::new(None) };
}

/// Diagnostics captured for a single panic.
#[derive(Debug, Default, Clone)]
pub struct PanicDiagnostics {
    /// The panic message extracted from the panic payload.
    pub message: Option<String>,
    /// The panic source location, e.g. `file.rs:123:45`.
    pub location: Option<String>,
    /// The backtrace captured at the panic site.
    pub backtrace: Option<String>,
}

impl fmt::Display for PanicDiagnostics {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "panic message: {}",
            self.message.as_deref().unwrap_or("unknown panic")
        )?;
        if let Some(location) = &self.location {
            write!(f, ", panic location: {location}")?;
        }
        if let Some(backtrace) = &self.backtrace {
            write!(f, "\npanic backtrace:\n{backtrace}")?;
        }
        Ok(())
    }
}

/// Extracts the message of a panic payload, in the same way the panic hook does.
fn payload_message(payload: &(dyn std::any::Any + Send)) -> Option<String> {
    payload
        .downcast_ref::<&str>()
        .map(|msg| (*msg).to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
}

/// Installs the panic hook used to capture [`PanicDiagnostics`].
///
/// This is idempotent: it is safe to call from multiple initialization entry points.
/// The previously installed hook is preserved and chained, so the default panic
/// output (and any other consumer's hook) keeps working.
pub fn install_panic_hook() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let prev_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let diagnostics = PanicDiagnostics {
                message: payload_message(info.payload()),
                location: info.location().map(|location| location.to_string()),
                backtrace: Some(Backtrace::force_capture().to_string()),
            };
            // A panic raised while a thread is being torn down may not have thread
            // locals anymore; such a record is simply not kept.
            let _ = LAST_PANIC.try_with(|slot| *slot.borrow_mut() = Some(diagnostics));

            prev_hook(info);
        }));
    });
}

/// Takes (and clears) the diagnostics of the most recent panic on the current thread,
/// but only if they belong to the panic carrying `message`, i.e. if the hook observed
/// exactly that message. A record left behind by an unrelated panic of the same thread
/// is dropped instead of being reported as the failure site. A message that already
/// contains a diagnostics section was enriched by an inner panic boundary and is not
/// enriched with a second (and misleading) location/backtrace again.
///
/// The marker is added by [`format_panic_message`].
pub fn take_last_panic_for(message: Option<&str>) -> Option<PanicDiagnostics> {
    let diagnostics = LAST_PANIC.with(|slot| slot.borrow_mut().take())?;
    if message.is_some_and(|message| message.contains(DIAGNOSTICS_MARKER)) {
        return None;
    }
    (diagnostics.message.as_deref() == message).then_some(diagnostics)
}

/// Prefix of the diagnostics section appended to a panic message.
const DIAGNOSTICS_MARKER: &str = "\n[panic diagnostics] ";

/// Formats a panic message together with the diagnostics captured for the panic.
///
/// The result contains [`DIAGNOSTICS_MARKER`], so subsequent panic boundaries know
/// that the message was already enriched and keep the original failure site.
pub fn format_panic_message(message: &str, diagnostics: &PanicDiagnostics) -> String {
    format!("{message}{DIAGNOSTICS_MARKER}{diagnostics}")
}

#[cfg(test)]
mod tests {
    use std::panic::AssertUnwindSafe;

    use super::*;

    #[test]
    #[allow(clippy::panic)] // the panic under test has to be raised with `panic!`
    fn captured_diagnostics_report_the_panic_site() {
        install_panic_hook();
        let panic_site = format!("{}:{}", file!(), line!() + 1);
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| panic!("boom")));

        let payload = result.expect_err("the closure must panic");
        let payload_message = payload_message(payload.as_ref());
        let diagnostics = take_last_panic_for(payload_message.as_deref())
            .expect("the hook must have recorded the panic");

        assert_eq!(diagnostics.message.as_deref(), Some("boom"));
        let location = diagnostics
            .location
            .as_deref()
            .expect("the hook must capture the panic location");
        assert!(
            location.starts_with(&panic_site),
            "unexpected panic location: {location}"
        );
        assert!(diagnostics.backtrace.is_some());
        assert!(diagnostics.to_string().contains("panic location: "));
        // the record is consumed
        assert!(take_last_panic_for(Some("boom")).is_none());
    }

    #[test]
    #[allow(clippy::panic)] // the panic under test has to be raised with `panic!`
    fn a_record_of_another_panic_is_not_reported() {
        install_panic_hook();
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| panic!("first")));
        drop(result);

        assert!(take_last_panic_for(Some("second")).is_none());
        assert!(take_last_panic_for(Some("first")).is_none());
    }

    #[test]
    #[allow(clippy::panic)] // the panic under test has to be raised with `panic!`
    fn an_already_enriched_message_is_not_enriched_again() {
        install_panic_hook();
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| panic!("boom")));
        let payload = result.expect_err("the closure must panic");
        let diagnostics = take_last_panic_for(payload_message(payload.as_ref()).as_deref())
            .expect("the hook must have recorded the panic");
        let enriched = format_panic_message("boom", &diagnostics);
        assert!(enriched.contains(DIAGNOSTICS_MARKER));

        // An inner panic boundary re-panics with the enriched error, which is caught
        // by an outer boundary. The outer boundary must not add another diagnostics
        // section (and must not report the re-panic location as the failure site).
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| panic!("{enriched}")));
        let payload = result.expect_err("the closure must panic");
        assert!(take_last_panic_for(payload_message(payload.as_ref()).as_deref()).is_none());
    }
}
