use std::path::PathBuf;

use super::Error;

#[test]
fn a_locked_store_names_the_holder_and_the_path() {
    let refusal = Error::DatabaseLocked {
        path: PathBuf::from("./hub"),
    };
    assert_eq!(
        refusal.to_string(),
        "a writer holds the store at ./hub; wait for it to close, or open a read session beside it as a user who may write in the store's folder",
        "the refusal names a writer, no process, and the store, and what a reader does instead"
    );
}

#[test]
fn a_unique_refusal_names_the_table_and_every_column_of_the_rule() {
    let refusal = Error::UniqueViolation {
        table: "t".to_owned(),
        column: "a, b, c".to_owned(),
        key: "1, x, 1".to_owned(),
    };
    assert_eq!(
        refusal.to_string(),
        "unique constraint violation: t (a, b, c) = (1, x, 1)"
    );
}

#[test]
fn a_principal_prints_its_actor_and_whom_it_acted_for() {
    use super::event::{Principal, PrincipalRef, Subject};
    let id = |issuer, name| Subject::id_ref(issuer, name).expect("a named subject");
    let printed = [
        (PrincipalRef::HOST, "host"),
        (PrincipalRef::SYSTEM, "system"),
        (Principal::of(id("agent", "planner")), "agent:planner"),
        (
            Principal::delegated(id("iroh", "node-1"), id("human", "alice")),
            "iroh:node-1 (on behalf of human:alice)",
        ),
    ];
    for (principal, text) in printed {
        assert_eq!(principal.to_string(), text);
        assert_eq!(principal.printed_len(), text.len(), "{text}");
    }
    // An empty issuer or subject names no one.
    for refused in [Subject::id("", "alice"), Subject::id("human", "")] {
        assert!(matches!(refused, Err(super::Error::PrincipalEmpty)));
    }
    // An agent or a person is an id their issuer gave out, and one with an empty name is no
    // one; a handle's principal is borrowed as it is.
    let ann = Principal::agent("ann").expect("named");
    assert_eq!(ann.as_deref(), Principal::of(id("agent", "ann")));
    let bob = Principal::human("bob").expect("named");
    assert_eq!(bob.as_deref(), Principal::of(id("human", "bob")));
    // An empty name is refused, so it can never stand for "no principal".
    for refused in [Principal::agent(""), Principal::human(String::new())] {
        assert!(matches!(refused, Err(super::Error::PrincipalEmpty)));
    }
    assert_eq!(
        <Principal>::try_from(bob.as_deref()).expect("a host's"),
        bob
    );
    // The engine's own principal, as a saved commit names it, cannot be kept as one a handle,
    // reader or sink acts as: alone, or on either side of a delegation.
    let ann = id("agent", "ann");
    for engine in [
        PrincipalRef::SYSTEM,
        Principal::delegated(Subject::System, ann),
        Principal::delegated(ann, Subject::System),
    ] {
        let kept = <Principal>::try_from(engine);
        assert!(
            matches!(kept, Err(super::Error::PrincipalSystem)),
            "{kept:?}"
        );
    }
}

#[test]
fn a_printed_principal_reads_back_one_way_and_is_made_at_its_charged_length() {
    use super::event::{Principal, Subject};
    let id = |issuer, name| Subject::id_ref(issuer, name).expect("a named subject");
    // A name holding the delegation's words, or a colon, prints escaped, so it never reads as
    // another principal.
    let posing = Principal::of(id("agent", "planner (on behalf of human:alice)"));
    let delegated = Principal::delegated(id("agent", "planner"), id("human", "alice"));
    assert_eq!(
        posing.to_string(),
        "agent:planner%20(on%20behalf%20of%20human%3Aalice)"
    );
    assert_eq!(
        delegated.to_string(),
        "agent:planner (on behalf of human:alice)"
    );
    assert_ne!(
        Principal::of(id("a:b", "c")).to_string(),
        Principal::of(id("a", "b:c")).to_string()
    );
    assert_eq!(Principal::of(id("a%3Ab", "c")).to_string(), "a%253Ab:c");
    // The string is made at exactly the length charged for it, however long the names.
    let long = "n: %".repeat(1000);
    for principal in [
        posing,
        delegated,
        Principal::of(id("oidc/okta", &long)),
        Principal::delegated(id(&long, "x"), id("human", &long)),
    ] {
        let printed = principal.printed();
        assert_eq!(printed, principal.to_string());
        assert_eq!(printed.len(), principal.printed_len());
        assert_eq!(printed.capacity(), printed.len());
    }
}

// Exhaustive even when an error has no fields. A new variant needs an example.
mod examples {
    use super::super::{ColumnType, Damage, Error, TxId, VectorIndexRef};
    use crate::{DiskHelp, EventId, GapValue, KeyHelp, MemoryHelp, OpenOption, Takes};
    use std::path::PathBuf;

    trait Sample {
        fn expected(&self) -> String;
        fn sample(at: usize, field: &'static str) -> Self;
    }

    macro_rules! sample {
        ($kind:ty, |$at:ident, $field:ident| $value:expr) => {
            impl Sample for $kind {
                fn expected(&self) -> String {
                    self.text(custom).into_owned()
                }
                fn sample($at: usize, $field: &'static str) -> Self {
                    $value
                }
            }
        };
    }

    sample!(String, |_at, field| field.to_owned());
    sample!(&'static str, |_at, field| field);
    sample!(std::sync::Arc<str>, |_at, field| field.into());
    sample!(PathBuf, |_at, field| field.into());
    sample!(u32, |at, _field| 7500 + at as u32);
    sample!(usize, |at, _field| 7500 + at);
    sample!(u64, |at, _field| 7500 + at as u64);
    sample!(f64, |at, _field| 0.125 + at as f64 * 0.25);
    sample!(EventId, |at, _field| EventId::new(TxId(8123), at as u32));
    sample!(Option<EventId>, |at, field| Some(EventId::sample(
        at, field
    )));
    sample!(ColumnType, |at, _field| if at.is_multiple_of(2) {
        ColumnType::Text
    } else {
        ColumnType::Integer
    });
    sample!(VectorIndexRef, |_at, _field| VectorIndexRef {
        table: "North".into(),
        column: "South".into()
    });
    sample!(Box<VectorIndexRef>, |at, field| Box::new(
        VectorIndexRef::sample(at, field)
    ));
    sample!(Box<Error>, |_at, _field| Box::new(Error::Raised {
        message: "Marigold".into()
    }));
    sample!(crate::user_texts::NotASearch, |_at, _field| {
        crate::user_texts::NotASearch::Join
    });
    sample!(crate::NotAWordIndex, |_at, _field| {
        crate::NotAWordIndex::NotOneColumn { columns: 2 }
    });
    sample!(crate::NotAClue, |_at, _field| crate::NotAClue::NoClue);
    sample!(crate::AvailabilityReason, |_at, _field| {
        crate::AvailabilityReason::Damaged
    });
    sample!(Damage, |_at, _field| Damage::Record);
    sample!(Vec<Takes>, |_at, _field| vec![Takes::Word {
        word: "Tulip"
    }]);
    sample!(MemoryHelp, |_at, _field| MemoryHelp::OpenWithLimit);
    sample!(Option<u64>, |at, _field| Some(7500 + at as u64));
    sample!(crate::HeldByRead, |_at, _field| crate::HeldByRead::OldRows);
    sample!(crate::EventsForRoom, |_at, _field| {
        crate::EventsForRoom::Kept
    });
    sample!(DiskHelp, |_at, _field| DiskHelp::EndReader);
    sample!(KeyHelp, |_at, _field| KeyHelp::DeleteAndInsert);
    sample!(OpenOption, |_at, _field| OpenOption::ResultRows);
    sample!(Option<crate::SqlStatement>, |_at, _field| Some(
        crate::SqlStatement::CreateTable
    ));

    impl Sample for crate::Diagnostic {
        fn sample(_: usize, field: &'static str) -> Self {
            Self {
                message: field.into(),
                ..Default::default()
            }
        }
        fn expected(&self) -> String {
            self.message.clone()
        }
    }

    fn custom(_: OpenOption) -> &'static str {
        "user_option"
    }

    fn value<T: Sample>(expected: &mut Vec<String>, key: &'static str) -> T {
        let value = T::sample(expected.len(), key);
        expected.push(value.expected());
        value
    }

    fn for_each(mut check: impl FnMut(Error, &str, &str, &[String])) {
        macro_rules! examples {
            ($($class:ident { $($kind:ident $({ $($field:ident),* })? $(($only:ident))?,)* })*) => {
                let describe = |error:&Error| match error {
                    $($(Error::$kind { .. } => (stringify!($kind),stringify!($class)),)*)*
                };
                let mut fields = Vec::new();
                $($({
                    fields.clear();
                    let error = Error::$kind $({ $($field:value(&mut fields,concat!("mark_",stringify!($field)))),* })? $((value(&mut fields,stringify!($only))))?;
                    let (kind,class) = describe(&error);
                    check(error,kind,class,&fields);
                })*)*
            };
        }
        examples! {
            sql {
                UnexpectedWord { line, column, word, statement },
                StatementEndsTooSoon { line, column, statement },
                SyntaxError { line, column },
                InvalidCreateSink { line, column },
                NestingTooDeep { depth, most },
                NumberOutOfRange { number },
                DuplicateClause { clause },
                NamedTwice { clause, name },
                InvalidValue { name, value, takes },
                InvalidVectorOption { index, option, value, takes },
                EventIdInvalid { text },
                StoreIdInvalid { text },
                ParameterNotBound { name },
                NotSupported { what },
                RecursiveCteNotSupported,
                SettingGivenAtOpen { setting },
                MaxSweepsNotSupported,
                IndexOptionsNotSupported { clause },
                Sq4NotSupported,
                RowVectorNotSupported,
                MatchNotSupported,
                StoredProcNotSupported,
                FunctionArgumentsNotSupported,
                FunctionNotSupported { name },
                ExistsNotSupported,
                CorrelatedSubqueryNotSupported,
                WindowFunctionNotSupported { function },
                WindowBesideGroupsNotSupported,
                ColumnNumberNotSupported,
                TableListNotSupported,
                FromWithoutTable,
                GraphWithoutColumns,
                NodeLabelNotSupported,
                GraphBesideJoinNotSupported,
                JsonOrderComparisonNotSupported,
                RowValueOrderComparisonNotSupported,
                NotSupportedInWrite { written },
                ExplainNotSupported,
                StatementGivesNoRows,
                PartitionNumbersUsedUp,
                WordRowNumbersUsedUp,
                FunctionMisplaced { function },
                RowValueMisplaced,
                RowValueLengthsDiffer,
                TextComparedWithJsonField { text, json },
                TextComparedWithJson,
                TextIsNotJson,
                JsonFieldOperandsInvalid,
                NotComparable { left, right },
                CannotCast { from, to },
                InvalidUuid { text },
                IntegerOutOfRange,
                DivisionByZero,
                RemainderOfReal,
                ArithmeticNeedsNumbers,
                NegateNeedsNumber,
                DistanceNeedsVectors,
                VectorLengthsDiffer,
                VectorNotFinite,
                NoSingleWordIndex { column, create },
                UnionLanguagesDiffer { column },
                TakesOnlyWords { function },
                FitWordsNotFixed,
                BestMatchArgumentsInvalid { because },
                RaiseNeedsText,
                AmbiguousColumn { column },
                AmbiguousOrderBy { column },
                ColumnNotGrouped { column },
                AggregateArgumentCount { function },
                AggregateNeedsNumbers { function, column },
                AggregateOfVectors { function },
                DistinctOrderByNotSelected,
                UnionColumnsDiffer,
                UnionOrderByExpression,
                CountParameterInvalid { clause, name },
                TableNamedTwice { name },
                TooManyColumnAliases,
                SubqueryColumnCount,
                SubqueryRowCount,
                SubqueryNotRun,
                InsertValueCount { table, values, columns },
                ColumnWrittenTwice { table, column },
                ConflictTargetNotUnique { table, columns },
                KeyValueCount { table, values },
                ValueNotKeyable,
                ReportTakesNoClause { clause, statement },
                SettingTakesNoClause { statement },
                NotCreateTable,
                NotAnEdgeTable { table },
                GraphStepBounds { min, max },
                NodeIdNotIndexed,
                NodeTableIdNotIndexed { table },
                GraphColumnComputed,
                GraphColumnTypesDiffer { column, types },
                GraphColumnNotFound { column },
                BfsDepthExceeded { depth, max },
                UnboundedTraversal,
                InvalidVectorValue { index, position },
                VectorIndexDimensionMismatch { index, expected, actual },
                UnknownVectorIndex { index },
                VectorPartitionLimitExceeded { index, max_partitions },
                VectorIndexedRouteUnavailable { index, reason },
                VectorIndexedFilterUnserved { index },
                VectorIndexedNarrowed { index },
                UseVectorRequiresVectorOrder,
                NotAVectorSearch { clause, because },
                UseRankRequiresVectorOrder,
                UseRankRequiresLimit,
                RankPolicyNotFound { index, sort_key },
                StatesExcludedFromSearch { table, name },
                TableNotFound { name },
                ColumnNotFound { table, column },
                IndexNotFound { table, index },
                DeclarationNotFound { kind, name },
                DeclarationNotFoundOnTable { kind, name, table },
                SinkNotDeclared { sink_name },
                ColumnTypeMismatch { table, column, expected, actual },
                ColumnNotNullable { table, column },
                UniqueViolation { table, column, key },
                ParentRowMissing { table, columns, parent, key },
                RowStillReferenced { table, columns, parent, key },
                ImmutableTable { table },
                ImmutableColumn { table, column },
                ImmutablePrimaryKey { table, column, key, new_value, help },
                InvalidStateTransition { table, column, from, to },
                CycleDetected { table, edge_type },
                PropagationAborted { table, state },
                KeyTooLong { table, key, bytes, limit },
                TxIdOutOfRange { value, max },
                Raised { message },
                TableExists { table },
                ColumnDeclaredTwice { table, column },
                PrimaryKeyTwice { table },
                DefaultNotConstant { table, column },
                ConstraintColumnNotFound { clause, column },
                ReferenceColumnCount { own, parent },
                ReferenceNotToKey { table, parent, columns },
                ReferenceTypesDiffer { table, column, parent },
                NoCountListToDrop,
                CountListTwice { table, columns },
                CountColumnTwice { table, columns },
                CountListNotIndexed { table, columns, indexes },
                CountListIsUnique { table, columns },
                RetainNamesDirection { clause },
                ImmutableWithHistory { table },
                ImmutableWithRetain { table },
                ImmutableState { table },
                KeyState { table },
                CurrentOnlyKeepsFirst { table },
                SyncSafeWithoutKey { table },
                SyncSafeWithoutDelivery { table },
                ExcludedStateUnknown { table, state },
                PropagateWithoutId { table },
                DagWithoutEdges { table },
                ExpiresTwice { table },
                RuleOnWrongType { table, rule, wanted },
                KeyColumnNotInEvents { table, column },
                PurgeColumnNotInEvents { table, column },
                PartitionColumnTwice { index },
                PartitionByItself { index },
                PartitionColumnNotFound { index },
                PartitionColumnType { index },
                PartitionColumnNullable { index },
                MaxPartitionsWithoutKey { index },
                ColumnNotIndexable { table, column, column_type },
                DuplicateIndex { table, index },
                WordIndexColumnInvalid { because },
                ReservedIndexName { table, name, prefix },
                IndexTooWide { table, index, columns },
                RankPolicyTableNotFound { index, joined },
                RankPolicyColumnNotFound { index, joined, column },
                RankPolicyNotIndexed { index, joined, column },
                RankPolicyJoinUnclear { index, joined, found, columns },
                RankPolicyFormula { index, error },
                RankPolicyColumnUnclear { index, joined, column },
                RankPolicyColumnNotNumeric { index, column },
                GrantTableNotFound { table, column, grants, access },
                GrantColumnNotFound { grants, column, wanted },
                GrantColumnType { grants, column, wanted, actual },
                SchemaNumbersUsedUp,
                TableStillReferenced { table, by },
                DeclarationStillUsed { kind, name, by_kind, by },
                NotAVectorColumn { table, column },
                AddedPrimaryKey { table, column },
                AddedNotNull { table, column },
                ColumnExists { table, column },
                ColumnInRoute { table, column, route },
                ColumnInRule { table, column, rule },
                ColumnStillReferenced { table, column },
                ColumnInIndex { table, column, index },
                ColumnInKey { table, column },
                ColumnOfEdges { table, column },
                ColumnInEventType { table, column, event_type },
                VectorPartitionKeyInUse { table, column, index },
                DropBlockedByRankPolicy { table, column, policy, index },
                AmbiguousIndex { index, tables },
                DeclarationExists { kind, name },
                FunctionNotOneStatement,
                FunctionBuiltIn { name },
                FunctionParameter { function, parameter },
                FunctionReadsTwoTables { function, first, second },
                FunctionCannotRun { kind, name, function, error },
                TriggerOnTwoChanges,
                TriggerFunctionTable { trigger, table, function, read },
                TriggerFunctionColumn { trigger, table, function, column },
                ScheduleNotWholeSeconds { every },
                ScheduleDueOutOfRange { schedule },
                ScheduleRunsCode { schedule },
                ScheduleWithoutCallback { schedule },
                ReservedEventType { name },
                IncludeWithoutRow,
                IncludeNotInEvents { event_type, column },
                SinkNeedsWaitingBytes { sink },
                SinkKindInUse { sink },
                RouteFiltersPurge { route },
                RouteFiltersSchedule { route, subject },
                RouteFilterNotInEvents { route, table, column },
                RouteComparesJson { table, column },
                RouteConditionNotTaken { part },
                RouteFunctionTable { route, table, function, read },
                RouteFunctionReadsRow { route, subject, function, read },
                RouteColumnNotFound { route, function, table, column },
                RouteColumnNotInKey { route, function, table, column },
                RouteColumnOmitted { route, function, table, column },
                NotADeclaration,
                DefinitionNamedTwice { name },
                DefinitionRefused { definition, error },
                DefinitionLineRefused { definition, line, error },
                DefinitionDiffers { name, store, file },
                MixedSchemaAndRowWrite,
                SchemaChanged,
                ConditionalUpdateConflict { count },
                RequiresStandaloneExecution { statement },
                TableListedTwice { table },
                NoErasureKey { table },
                CallbackMissing { declaration, code },
                TriggerCascadeDepthExceeded { trigger_name, depth },
                TriggerFunctionFailed { trigger_name, function_name, error },
                TriggerCallbackFailed { trigger_name, panic },
                ScheduleMissedRuns { schedule, missed_runs },
                CallbackActive { callback, waited_ms },
                CallbackReentry { operation },
                ControlInCallback,
                StatementInSink { statement },
                MaintenancePanicked { panic },
                MaintenanceFailed { reason },
                SinkBacklogFull { sink },
                SinkNotAtEvent { sink, event_id, at },
                CommitCauseIncomplete,
                SinkIsSqlFunction { sink },
                SinkPrincipalMismatch,
                HistoryTrimmed { requested, oldest },
                EventNotSaved { requested, newest },
                LogEmpty { requested },
                TooManyEvents,
                EventPartTooLong,
                SinkBytesUncountable { sink },
                EventNeedsItsRow,
                EventWithoutTable { table },
                EventWithoutColumn { table, column },
                PrincipalEmpty,
                PrincipalSystem,
                ContextScopeViolation { table },
                ScopeLabelViolation { table },
                AclDenied { table },
                PrincipalRequired { table },
                AdminRequired { statement },
                ReadOnlySession,
                StatementTimeout,
                QueryCanceled,
                AuthoritativeErasure,
                ReadEndedForWrite { held },
                HandlerConnected,
                DatabaseOpenInThisProcess { path },
                OpenCancelled { path },
                StoreClosed { path },
                JobsUnknown { path },
                JobsNotWritten { path },
                MemoryLimitAboveOpen { limit_bytes },
                CompactionRatios { start, stop },
            }
            command {
                CursorInvalidStatement,
            }
            io {
                ReadLimitExceeded { option, value },
                TableNotAllowed { table },
                ReportNotAllowed,
                OwnerNotRunning,
                OwnerNotServing,
                OwnerRefused { reason },
                OwnerFormatDiffers { writer, release, format },
                RequestWithoutFormat,
                NamespaceNotServed,
                OwnerLimitExceeded { part, bytes, most },
                OwnerDisconnected,
                WriterSockPathTooLong,
                WriterSockNotASocket,
                StoreMissing { path },
                DatabaseLocked { path },
                HeldByReaders { path },
                StoreStillHeld { path },
                StoreCorrupted { path, reason },
                StoreFormatNewer { path, release, number },
                NotAStore { path },
                OpenedPastDamage { path, error },
                StoreIo { operation, path, reason },
                RowsErasedPurgeUnfinished { error },
                CommitNotFinished { path },
                StagedOnOlderCommit,
                GrowthNotCutBack,
                DataIsNotAFile,
                DiskUsageNotCounted,
                ReadersFolderMissing { path },
                DiskLimitExceeded { operation, current_bytes, limit_bytes, help },
                DiskFull { operation, current_bytes, limit_bytes, free_bytes, events },
                MemoryLimitExceeded { operation, requested_bytes, available_bytes, limit_bytes, help },
            }
        }
    }

    #[test]
    fn every_error_fills_in_its_texts() {
        let mut missing = Vec::new();
        for_each(|error, kind, _, fields| {
            let shown = error.diagnostic_with(custom);
            let text = std::iter::once(&shown.message)
                .chain(&shown.note)
                .chain(&shown.help)
                .chain(&shown.usage)
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join("\n");
            assert!(!shown.message.is_empty(), "{kind}: {text}");
            for field in fields {
                if !text.contains(field) {
                    missing.push(format!("{kind} lacks {field} in {text}"));
                }
            }
            assert!(
                shown.help.iter().all(|act| !shown.message.contains(act)),
                "{text}"
            );
        });
        assert!(missing.is_empty(), "{}", missing.join("\n"));
    }

    #[test]
    fn no_two_errors_have_one_kind() {
        let mut seen = std::collections::BTreeSet::new();
        for_each(|error, kind, _, _| {
            assert_eq!(error.name(), kind);
            assert!(seen.insert(kind.to_lowercase()), "{kind}");
        });
    }

    #[test]
    fn every_error_keeps_its_class() {
        for_each(|error, kind, class, _| assert_eq!(error.class(), class, "{kind}"));
    }

    #[test]
    fn an_option_is_named_by_its_reader() {
        for_each(|error, kind, _, _| {
            let fields =
                format!("{:?}", error.diagnostic_with(custom)).replace("ReadLimits::tables", "");
            assert!(
                !fields.contains("ReadLimits::") && !fields.contains("DatabaseOpenOptions::"),
                "{kind}: {fields}"
            );
        });
    }
}

#[test]
fn a_language_is_found_by_its_name_and_says_it_again() {
    use super::{LANGUAGES, Language};
    for (at, name) in LANGUAGES.into_iter().enumerate() {
        let language = Language::named(name).unwrap_or_else(|| panic!("{name} is a language"));
        assert_eq!(
            Language::named(&name.to_uppercase()),
            Some(language),
            "capitals name the same language"
        );
        assert_eq!(
            (language.name(), language.at()),
            (name, at),
            "a declaration is printed with the language it was given"
        );
    }
    for unknown in ["klingon", "", "englis"] {
        assert_eq!(
            Language::named(unknown),
            None,
            "'{unknown}' is refused, never taken for another language"
        );
    }
}
