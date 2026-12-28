// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::model::{
    OptionName, OptionValue, PipelineFailureStage, PipelineOutcome, ResolvedOption, ScriptAdapter,
    SecretOptionValue,
};
use super::runner::{
    CompatibilityFacts, ExecutionDisposition, MAX_SCRIPT_OUTPUT_BYTES, NzbgetScriptStatus,
    bounded_output_for_test, cancellation_grace_for_test, exit_disposition_for_test,
    option_secrets, redact_bytes_for_test,
};
use std::path::PathBuf;
use std::time::Duration;

use super::runner_fixtures::{contract, request};

#[test]
fn sab_adapter_supplies_the_documented_eight_arguments_and_sab_variables() {
    let mut request = request(ScriptAdapter::Sabnzbd);
    request.options = vec![ResolvedOption::new(
        OptionName::new("ApiKey").unwrap(),
        OptionValue::String("value".into()),
    )];
    let (args, env) = contract(&request);

    assert_eq!(
        args,
        vec![
            "/complete/job".to_string(),
            "example.nzb".to_string(),
            "Example Job".to_string(),
            String::new(),
            "movies".to_string(),
            "alt.binaries.test".to_string(),
            // Extract failure is SABnzbd's status 2.
            "2".to_string(),
            String::new(),
        ]
    );
    assert_eq!(env.get("SAB_NZO_ID").unwrap(), "42");
    assert_eq!(env.get("SAB_FINAL_NAME").unwrap(), "Example Job");
    assert_eq!(env.get("SAB_FILENAME").unwrap(), "example.nzb");
    assert_eq!(env.get("SAB_CAT").unwrap(), "movies");
    assert_eq!(env.get("SAB_GROUP").unwrap(), "alt.binaries.test");
    assert_eq!(env.get("SAB_COMPLETE_DIR").unwrap(), "/complete/job");
    assert_eq!(env.get("SAB_STATUS").unwrap(), "Running");
    assert_eq!(env.get("SAB_PP_STATUS").unwrap(), "2");
    assert_eq!(
        env.get("SAB_URL").unwrap(),
        "https://example.invalid/failure"
    );
    assert_eq!(env.get("SAB_REPAIR").unwrap(), "1");
    assert_eq!(env.get("SAB_UNPACK").unwrap(), "1");
    assert_eq!(env.get("SAB_SCRIPT").unwrap(), "run.sh");
    assert_eq!(env.get("SAB_OPTION_APIKEY").unwrap(), "value");
    // Fields weaver has no equivalent for are still present and empty, because
    // SABnzbd scripts read them unconditionally.
    for empty in [
        "SAB_CORRECT_PASSWORD",
        "SAB_DUPLICATE",
        "SAB_DUPLICATE_KEY",
        "SAB_ENCRYPTED",
        "SAB_OVERSIZED",
        "SAB_PP",
        "SAB_PRIORITY",
        "SAB_UNWANTED_EXT",
        "SAB_FAILURE_URL",
    ] {
        assert_eq!(env.get(empty).map(String::as_str), Some(""), "{empty}");
    }
}

#[test]
fn sab_pipeline_status_follows_the_failing_stage() {
    let mut request = request(ScriptAdapter::Sabnzbd);
    for (stage, expected) in [
        (PipelineFailureStage::Verify, "1"),
        (PipelineFailureStage::Repair, "1"),
        (PipelineFailureStage::Extract, "2"),
        (PipelineFailureStage::Move, "2"),
        (PipelineFailureStage::Download, "-1"),
    ] {
        request.context.pipeline_outcome = PipelineOutcome::Failed {
            stage,
            failure: weaver_server_jobs::jobs::job_failure::JobFailure::unclassified("y"),
        };
        let (_, env) = contract(&request);
        assert_eq!(env.get("SAB_PP_STATUS").map(String::as_str), Some(expected));
    }
    request.context.pipeline_outcome = PipelineOutcome::Succeeded;
    let (_, env) = contract(&request);
    assert_eq!(env.get("SAB_PP_STATUS").map(String::as_str), Some("0"));
}

#[test]
fn nzbget_variables_reach_a_script_alongside_the_positional_arguments() {
    let mut request = request(ScriptAdapter::Nzbget);
    request.options = vec![ResolvedOption::new(
        OptionName::new("Server.Timeout").unwrap(),
        OptionValue::Integer(30),
    )];
    request.context.compatibility = CompatibilityFacts {
        health_milli: 900,
        critical_health_milli: 800,
        data_dir: Some(PathBuf::from("/data")),
        intermediate_dir: Some(PathBuf::from("/data/intermediate")),
        complete_dir: Some(PathBuf::from("/data/complete")),
        temp_dir: Some(PathBuf::from("/tmp")),
        app_dir: Some(PathBuf::from("/opt/weaver")),
        previous_script_status: NzbgetScriptStatus::Success,
        tags: vec!["hd".to_owned(), "TV".to_owned()],
        ..CompatibilityFacts::default()
    };
    let (args, env) = contract(&request);

    // Every script is handed both conventions, so one written for either
    // program finds what it reads.
    assert_eq!(args.len(), 8);
    assert_eq!(env.get("SAB_NZO_ID").unwrap(), "42");
    assert_eq!(env.get("NZBPP_NZBID").unwrap(), "42");
    assert_eq!(env.get("NZBPP_NZBNAME").unwrap(), "Example Job");
    assert_eq!(env.get("NZBPP_DIRECTORY").unwrap(), "/complete/job");
    assert_eq!(env.get("NZBPP_NZBFILENAME").unwrap(), "example.nzb");
    assert_eq!(env.get("NZBPP_QUEUEDFILE").unwrap(), "example.nzb");
    assert_eq!(env.get("NZBPP_FINALDIR").unwrap(), "/complete/job");
    assert_eq!(env.get("NZBPP_CATEGORY").unwrap(), "movies");
    assert_eq!(env.get("NZBPP_TAGS").unwrap(), "hd,TV");
    assert_eq!(env.get("NZBPP_STATUS").unwrap(), "FAILURE/UNPACK");
    assert_eq!(env.get("NZBPP_TOTALSTATUS").unwrap(), "FAILURE");
    assert_eq!(env.get("NZBPP_SCRIPTSTATUS").unwrap(), "SUCCESS");
    assert_eq!(env.get("NZBPP_PARSTATUS").unwrap(), "2");
    assert_eq!(env.get("NZBPP_UNPACKSTATUS").unwrap(), "2");
    assert_eq!(env.get("NZBPP_HEALTH").unwrap(), "900");
    assert_eq!(env.get("NZBPP_CRITICALHEALTH").unwrap(), "800");
    // Options keep their documented name and also gain the normalized alias,
    // because legacy scripts read whichever the manifest declared.
    assert_eq!(env.get("NZBPO_Server.Timeout").unwrap(), "30");
    assert_eq!(env.get("NZBPO_SERVER_TIMEOUT").unwrap(), "30");
    assert_eq!(env.get("NZBOP_MainDir").unwrap(), "/data");
    assert_eq!(env.get("NZBOP_MAINDIR").unwrap(), "/data");
    assert_eq!(env.get("NZBOP_InterDir").unwrap(), "/data/intermediate");
    assert_eq!(env.get("NZBOP_DestDir").unwrap(), "/data/complete");
    assert_eq!(env.get("NZBOP_TempDir").unwrap(), "/tmp");
    assert_eq!(env.get("NZBOP_AppDir").unwrap(), "/opt/weaver");
    assert_eq!(env.get("NZBOP_Version").unwrap(), "16.0-weaver");
    assert_eq!(env.get("NZBOP_VERSION").unwrap(), "16.0-weaver");
}

#[test]
fn nzbget_pipeline_status_follows_the_failing_stage_and_success_detail() {
    let mut request = request(ScriptAdapter::Nzbget);
    for (stage, expected) in [
        (PipelineFailureStage::Download, "FAILURE/HEALTH"),
        (PipelineFailureStage::Verify, "FAILURE/PAR"),
        (PipelineFailureStage::Repair, "FAILURE/PAR"),
        (PipelineFailureStage::Extract, "FAILURE/UNPACK"),
        (PipelineFailureStage::Move, "FAILURE/MOVE"),
    ] {
        request.context.pipeline_outcome = PipelineOutcome::Failed {
            stage,
            failure: weaver_server_jobs::jobs::job_failure::JobFailure::unclassified("y"),
        };
        let (_, env) = contract(&request);
        assert_eq!(env.get("NZBPP_STATUS").map(String::as_str), Some(expected));
    }
    request.context.pipeline_outcome = PipelineOutcome::Succeeded;
    let (_, env) = contract(&request);
    assert_eq!(env.get("NZBPP_STATUS").unwrap(), "SUCCESS/ALL");
    request.context.par_status = 0;
    request.context.unpack_status = 0;
    let (_, env) = contract(&request);
    assert_eq!(env.get("NZBPP_STATUS").unwrap(), "SUCCESS/HEALTH");
}

#[test]
fn boolean_options_use_the_yes_no_spelling_both_ecosystems_expect() {
    let mut request = request(ScriptAdapter::Nzbget);
    request.options = vec![
        ResolvedOption::new(
            OptionName::new("Enabled").unwrap(),
            OptionValue::Boolean(true),
        ),
        ResolvedOption::new(
            OptionName::new("Disabled").unwrap(),
            OptionValue::Boolean(false),
        ),
    ];
    let (_, env) = contract(&request);
    assert_eq!(env.get("NZBPO_Enabled").unwrap(), "yes");
    assert_eq!(env.get("NZBPO_Disabled").unwrap(), "no");
}

#[test]
fn secret_options_reach_the_script_verbatim() {
    let mut request = request(ScriptAdapter::Nzbget);
    request.options = vec![ResolvedOption::new(
        OptionName::new("Token").unwrap(),
        OptionValue::Secret(SecretOptionValue::from_admin_input("hunter2")),
    )];
    let (_, env) = contract(&request);
    assert_eq!(env.get("NZBPO_Token").unwrap(), "hunter2");
}

// What a run's output is cleared of for a plain input that names secrets:
// each of them, wherever the script prints it from.
#[test]
fn an_input_that_names_secrets_is_cleared_of_each() {
    let value = OptionValue::Secret(SecretOptionValue::holding(
        "https://mail.example/hunter2?k=sw0rdfish",
        vec!["hunter2".into(), "sw0rdfish".into()],
    ));
    let cleared = option_secrets(&value);
    for held in ["hunter2", "sw0rdfish"] {
        assert!(cleared.contains(&held.as_bytes().to_vec()), "{held}");
    }
    let mut request = request(ScriptAdapter::Sabnzbd);
    request.options = vec![ResolvedOption::new(OptionName::new("Url").unwrap(), value)];
    let (_, env) = contract(&request);
    for name in ["WEAVER_INPUT_URL", "SAB_OPTION_URL", "NZBPO_Url"] {
        assert_eq!(
            env.get(name).unwrap(),
            "https://mail.example/hunter2?k=sw0rdfish",
            "{name}"
        );
    }
}

#[test]
fn an_exit_code_reads_the_same_for_every_script() {
    use ExecutionDisposition::{Failed, Skipped, Succeeded};
    // Zero, and the two codes NZBGet scripts report success with.
    for code in [0, 92, 93] {
        assert_eq!(exit_disposition_for_test(Some(code)), Succeeded, "{code}");
    }
    // The script decided it had nothing to do.
    assert_eq!(exit_disposition_for_test(Some(95)), Skipped);
    for code in [1, 2, 94, 127, -1] {
        assert_eq!(exit_disposition_for_test(Some(code)), Failed, "{code}");
    }
    // Ended by a signal.
    assert_eq!(exit_disposition_for_test(None), Failed);
}

#[test]
fn a_run_is_told_which_instance_it_is_and_given_its_inputs() {
    let mut request = request(ScriptAdapter::Sabnzbd);
    request.options = vec![
        ResolvedOption::new(
            OptionName::new("ApiKey").unwrap(),
            OptionValue::String("value".into()),
        ),
        ResolvedOption::new(
            OptionName::new("Server.Timeout").unwrap(),
            OptionValue::String("30".into()),
        ),
    ];
    request.context.compatibility = CompatibilityFacts {
        data_dir: Some(PathBuf::from("/data")),
        complete_dir: Some(PathBuf::from("/data/complete")),
        ..CompatibilityFacts::default()
    };
    let (_, env) = contract(&request);

    assert_eq!(env.get("WEAVER_RUN_ID").unwrap(), "run-1");
    assert_eq!(env.get("WEAVER_INSTANCE_ID").unwrap(), "instance-1");
    assert_eq!(env.get("WEAVER_INSTANCE_NAME").unwrap(), "Example instance");
    assert_eq!(env.get("WEAVER_TRIGGER").unwrap(), "post_processing");
    assert_eq!(
        env.get("WEAVER_VERSION").unwrap(),
        env!("CARGO_PKG_VERSION")
    );
    assert_eq!(env.get("WEAVER_DATA_DIR").unwrap(), "/data");
    assert_eq!(env.get("WEAVER_COMPLETE_DIR").unwrap(), "/data/complete");
    assert_eq!(env.get("WEAVER_JOB_ID").unwrap(), "42");
    assert_eq!(env.get("WEAVER_JOB_NAME").unwrap(), "Example Job");
    assert_eq!(env.get("WEAVER_CATEGORY").unwrap(), "movies");
    assert_eq!(env.get("WEAVER_DIRECTORY").unwrap(), "/complete/job");
    assert_eq!(env.get("WEAVER_FINAL_DIRECTORY").unwrap(), "/complete/job");
    assert_eq!(env.get("WEAVER_STATUS").unwrap(), "FAILURE");
    // An input is sent under all three spellings.
    assert_eq!(env.get("WEAVER_INPUT_APIKEY").unwrap(), "value");
    assert_eq!(env.get("WEAVER_INPUT_SERVER_TIMEOUT").unwrap(), "30");
    assert_eq!(env.get("SAB_OPTION_APIKEY").unwrap(), "value");
    assert_eq!(env.get("NZBPO_ApiKey").unwrap(), "value");
    assert_eq!(env.get("NZBPO_Server.Timeout").unwrap(), "30");
    // A run that was given no way to call back is not told of one.
    assert!(!env.contains_key("WEAVER_API_URL"));
    assert!(!env.contains_key("WEAVER_RUN_TOKEN"));

    request.identity.api_url = Some("http://127.0.0.1:6789".into());
    request.identity.token = Some("run-token".into());
    let (_, env) = contract(&request);
    assert_eq!(env.get("WEAVER_API_URL").unwrap(), "http://127.0.0.1:6789");
    assert_eq!(env.get("WEAVER_RUN_TOKEN").unwrap(), "run-token");
}

#[test]
fn an_nzbget_run_that_can_call_back_is_told_the_control_address() {
    let mut request = request(ScriptAdapter::Nzbget);
    let (_, env) = contract(&request);
    for name in [
        "NZBOP_ControlIP",
        "NZBOP_ControlPort",
        "NZBOP_ControlUsername",
        "NZBOP_ControlPassword",
    ] {
        assert!(!env.contains_key(name), "{name}");
    }

    request.identity.api_url = Some("http://127.0.0.1:6789/weaver/graphql".into());
    request.identity.token = Some("run-token".into());
    let (_, env) = contract(&request);
    assert_eq!(env.get("NZBOP_ControlIP").unwrap(), "127.0.0.1");
    assert_eq!(env.get("NZBOP_CONTROLIP").unwrap(), "127.0.0.1");
    assert_eq!(env.get("NZBOP_ControlPort").unwrap(), "6789");
    assert_eq!(env.get("NZBOP_ControlUsername").unwrap(), "weaver");
    assert_eq!(env.get("NZBOP_ControlPassword").unwrap(), "run-token");
    assert_eq!(env.get("NZBOP_CONTROLPASSWORD").unwrap(), "run-token");

    request.identity.api_url = Some("http://[::1]:6789/graphql".into());
    let (_, env) = contract(&request);
    assert_eq!(env.get("NZBOP_ControlIP").unwrap(), "[::1]");

    // An address without a token gives the script nothing to call back with.
    request.identity.token = None;
    let (_, env) = contract(&request);
    assert!(!env.contains_key("NZBOP_ControlPassword"));
    assert!(!env.contains_key("NZBOP_ControlIP"));
}

#[test]
fn user_cancellation_grace_is_capped_at_five_seconds() {
    assert_eq!(
        cancellation_grace_for_test(Duration::from_secs(10)),
        Duration::from_secs(5)
    );
    assert_eq!(
        cancellation_grace_for_test(Duration::from_secs(3)),
        Duration::from_secs(3)
    );
}

#[test]
fn captured_output_keeps_the_tail_within_the_persisted_cap() {
    let line = vec![b'x'; 1024];
    let count = (MAX_SCRIPT_OUTPUT_BYTES as usize / line.len()) + 8;
    let (output, truncated) = bounded_output_for_test(vec![line.clone(); count]);
    assert!(truncated, "an over-cap script must report truncation");
    assert!(output.len() as u64 <= MAX_SCRIPT_OUTPUT_BYTES);

    let (output, truncated) = bounded_output_for_test(vec![b"short\n".to_vec()]);
    assert!(!truncated);
    assert_eq!(output, b"short\n");
}

#[test]
fn secrets_are_removed_from_captured_output() {
    let secrets = vec![b"hunter2".to_vec()];
    let redacted = redact_bytes_for_test(b"token=hunter2 and hunter2 again", &secrets);
    assert_eq!(
        String::from_utf8(redacted).unwrap(),
        "token=[REDACTED] and [REDACTED] again"
    );
    // An empty secret must not turn every byte boundary into a redaction.
    let untouched = redact_bytes_for_test(b"plain", &[Vec::new()]);
    assert_eq!(untouched, b"plain");
}

#[test]
fn a_script_of_either_adapter_is_told_whether_its_folder_is_on_a_share() {
    use super::model::DirectoryKind;
    use weaver_server_disk::store::Location;

    for adapter in [ScriptAdapter::Sabnzbd, ScriptAdapter::Nzbget] {
        for (folder, word) in [
            ("/complete/job", "local"),
            ("/smb/nas/media/complete/job", "share"),
            // It begins as a share's does and names none.
            ("/smb/nas", "local"),
        ] {
            let mut request = request(adapter);
            request.context.final_directory = PathBuf::from(folder);
            request.context.compatibility.directory_kind =
                DirectoryKind::of(&Location::from_text(folder));
            let (args, env) = contract(&request);
            assert_eq!(env.get("WEAVER_DIRECTORY_KIND").unwrap(), word);
            assert_eq!(args[0], folder);
            for name in [
                "SAB_COMPLETE_DIR",
                "NZBPP_DIRECTORY",
                "NZBPP_FINALDIR",
                "WEAVER_DIRECTORY",
                "WEAVER_FINAL_DIRECTORY",
            ] {
                assert_eq!(env.get(name).unwrap(), folder, "{name}");
            }
        }
    }
}

// Output a script moved to a folder on this machine is all its later scripts
// are handed; one that only named a final folder left the job's on its share.
#[test]
fn a_script_that_moves_its_output_here_changes_what_the_next_is_told() {
    use super::effects::JobScriptEffects;
    use super::model::DirectoryKind;

    let here = PathBuf::from("/complete/moved");
    for (effects, word) in [
        (
            JobScriptEffects {
                final_directory: Some(here.clone()),
                ..Default::default()
            },
            "share",
        ),
        (
            JobScriptEffects {
                directory: Some(here),
                ..Default::default()
            },
            "local",
        ),
    ] {
        let mut request = request(ScriptAdapter::Nzbget);
        request.context.compatibility.directory_kind = DirectoryKind::Share;
        effects.apply_to_context(&mut request.context);
        let (_, env) = contract(&request);
        assert_eq!(env.get("WEAVER_DIRECTORY_KIND").unwrap(), word);
    }
}
