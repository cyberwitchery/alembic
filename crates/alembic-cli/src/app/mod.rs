//! cli entrypoint for alembic.

pub mod config;
pub(crate) mod exit;
mod io;
mod skill;
mod state;
mod version;

use alembic_adapter_registry::{create_backend, Plugin};
use alembic_engine::{
    apply_plan, build_plan, guard_drift_report, guard_schema_provisioning, guard_stale_plan,
    load_inventory, load_inventory_unvalidated, plan_write_only, render_plan, select_ops, Backend,
    DriftReport, InputError, Plan, StateLock, StateStore,
};
use anyhow::{anyhow, Context, Result};
use clap::{CommandFactory, Parser, Subcommand};
use clap_complete::{generate, Shell};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use self::io::{
    announce_written, read_plan, write_apply_report, write_drift_report, write_inventory,
    write_plan, write_validation_report, SkippedOp,
};
use self::state::{load_state, load_state_with_context, print_state_context};
use crate::app::config::AppConfig;
use alembic_core::{TypeName, Uid};
use std::collections::BTreeSet;

#[cfg(test)]
use self::state::{journal_dir, resolve_state_backend_config, state_path, StateBackendConfig};
#[cfg(test)]
use alembic_adapter_django::emit::Runner;
use alembic_adapter_sdk::{AdapterApplyError, ApplyReport, Op, StateData, Tense};
#[cfg(test)]
use alembic_engine::PostgresTlsMode;

/// top-level cli definition.
#[derive(Parser)]
#[command(name = "alembic", version)]
#[command(about = "move network data between the systems that hold it and the ones that need it")]
#[command(long_about = "\
move network data between the systems that hold it and the ones that need it.

import reads a system through its adapter, map reshapes it into a vendor-neutral
model you define, and plan diffs that model against a backend. none of them
write; apply is the only command that does.

File formats are chosen by file extension:
  - inventories (IR) are authored as YAML or JSON: a .json extension is parsed as
    JSON, anything else (.yaml, .yml, or no extension) is parsed as YAML. each
    inventory carries a schema block plus optional include/imports.
  - plans (plan --output), the validation report (validate --output), the drift
    report (plan --report --output), observed or transformed IR (import --output
    and map --output), and the apply report (apply --output) are written as YAML
    to a .yaml or .yml path and as JSON to anything else.
  - apply --plan reads a plan by the same rule: YAML from a .yaml or .yml path,
    JSON otherwise; pass - to read a JSON plan from stdin.")]
pub(crate) struct Cli {
    #[command(subcommand)]
    command: Command,
}

/// cli subcommands.
#[derive(Subcommand)]
enum Command {
    /// validate an inventory against its schema, without touching a backend.
    Validate {
        /// inventory file to validate (yaml or json).
        #[arg(short = 'f', long)]
        file: PathBuf,
        /// where to write the validation report (yaml or json by extension);
        /// written on both outcomes, with an empty `errors` list when the
        /// inventory validates.
        #[arg(short = 'o', long)]
        output: Option<PathBuf>,
    },
    /// compute a deterministic plan (desired vs observed) and write it to a file.
    Plan {
        /// inventory file to plan from (yaml or json).
        #[arg(short = 'f', long)]
        file: PathBuf,
        /// where to write the plan, or the drift report under --report (yaml or
        /// json by extension); required unless --report or --dry-run, and
        /// rejected with --dry-run, which prints the plan instead of writing it.
        #[arg(
            short = 'o',
            long,
            required_unless_present_any = ["report", "dry_run"],
            conflicts_with = "dry_run"
        )]
        output: Option<PathBuf>,
        /// backend name (netbox, nautobot, infrahub, generic, peeringdb, django,
        /// external); credentials come from the environment.
        #[arg(long)]
        backend: Option<String>,
        /// path to a backend config file instead of --backend plus env vars.
        #[arg(long)]
        backend_config: Option<PathBuf>,
        /// run adapter schema provisioning (ensure_schema) now, before observing;
        /// gated by --allow-delete when it would delete schema.
        #[arg(long, default_value_t = false, conflicts_with = "dry_run")]
        provision: bool,
        /// print the raw json plan to stdout instead of writing it to a file.
        #[arg(long, default_value_t = false)]
        dry_run: bool,
        /// print a read-only drift report (desired vs observed) and exit without
        /// writing a plan file or saving state; --output writes the same report
        /// to a file. exits 2 on drift. mutually exclusive with --dry-run.
        #[arg(long, default_value_t = false, conflicts_with = "dry_run")]
        report: bool,
        /// allow the plan to include deletes (objects, and destructive schema
        /// provisioning) for objects present on the backend but not declared.
        #[arg(long, default_value_t = false)]
        allow_delete: bool,
        /// do not adopt backend objects by key match: state-known objects still
        /// match, everything else plans as a create. adoption binds identity,
        /// so this is the cautious mode for first contact with a populated
        /// backend. conflicts with --allow-delete: refusing to identify a
        /// backend object by key is refusing to know enough to replace it.
        #[arg(long, default_value_t = false, conflicts_with = "allow_delete")]
        no_adopt: bool,
    },
    /// apply a plan to a backend (the only command that writes).
    Apply {
        /// plan file produced by `alembic plan` (yaml or json by extension);
        /// pass `-` to read a json plan from stdin.
        #[arg(short = 'p', long)]
        plan: PathBuf,
        /// where to write the apply report (uid -> backend id per applied
        /// op); written only when the apply succeeds.
        #[arg(short = 'o', long)]
        output: Option<PathBuf>,
        /// backend name; credentials come from the environment.
        #[arg(long)]
        backend: Option<String>,
        /// path to a backend config file instead of --backend plus env vars.
        #[arg(long)]
        backend_config: Option<PathBuf>,
        /// allow delete ops (object and destructive schema deletes) in the plan.
        #[arg(long, default_value_t = false)]
        allow_delete: bool,
        /// prompt for confirmation per operation, applying only approved ops;
        /// cannot be combined with `--plan -`, since stdin carries the plan.
        #[arg(short = 'i', long, default_value_t = false)]
        interactive: bool,
        /// apply only the operations of these uids (repeat or comma-separate);
        /// refused when a selected op depends on one left out.
        #[arg(long, value_delimiter = ',', conflicts_with = "interactive")]
        only: Vec<Uid>,
        /// file of uids to apply, whitespace-separated, as for --only.
        #[arg(long, conflicts_with = "interactive")]
        only_file: Option<PathBuf>,
        /// apply without first checking that the backend still holds what the
        /// plan was diffed against.
        #[arg(long, default_value_t = false)]
        no_stale_check: bool,
    },
    /// transform an ir inventory into another ir inventory (ir -> ir).
    // `transform` carries its own --spec and prints to stdout, so the inventory
    // flow's args have nowhere to go under it. rejected at parse time, like -o
    // with --dry-run, rather than by a hand-written check with its own exit code
    #[command(args_conflicts_with_subcommands = true)]
    Map {
        #[command(subcommand)]
        action: Option<MapAction>,
        /// input ir inventory file.
        #[arg(short = 'f', long)]
        file: Option<PathBuf>,
        /// map specification (target schema + rules).
        #[arg(long)]
        spec: Option<PathBuf>,
        /// where to write the transformed inventory (yaml or json by extension).
        #[arg(short = 'o', long)]
        output: Option<PathBuf>,
    },
    /// observe a backend's live state into the data model.
    Import {
        /// where to write the observed inventory (yaml or json by extension).
        #[arg(short = 'o', long)]
        output: PathBuf,
        /// inventory whose schema selects which types to observe.
        #[arg(short = 'f', long)]
        file: PathBuf,
        /// backend name; credentials come from the environment.
        #[arg(long)]
        backend: Option<String>,
        /// path to a backend config file instead of --backend plus env vars.
        #[arg(long)]
        backend_config: Option<PathBuf>,
        /// observe without identity memory: every uid is minted from its
        /// (type, key), so a backend-side rename reads as a new object.
        #[arg(long)]
        stateless: bool,
    },
    /// install or print the agent skills this binary carries.
    Skill {
        #[command(subcommand)]
        action: SkillAction,
    },
    /// emit shell completion script to stdout
    Completion {
        #[arg(value_enum)]
        shell: Shell,
    },
    /// print the version, or with --json what this binary can do.
    Version {
        /// print the version, backends, protocol and features as json.
        #[arg(long, default_value_t = false)]
        json: bool,
    },
}

/// skill subcommands.
#[derive(Subcommand)]
enum SkillAction {
    /// list the skills embedded in this binary.
    List,
    /// print a skill to stdout, for a host that reads no skills directory.
    Show {
        /// skill name, as `list` reports it.
        name: Option<String>,
    },
    /// write a skill to a skills directory.
    Install {
        /// skill name, as `list` reports it.
        name: Option<String>,
        /// skills root to install under; the file lands at `<dir>/<name>/SKILL.md`.
        #[arg(long, default_value = skill::DEFAULT_SKILLS_DIR)]
        dir: PathBuf,
        /// replace a file not installed by alembic, or one modified since install.
        #[arg(long, default_value_t = false)]
        force: bool,
    },
}

/// map subcommands.
#[derive(Subcommand)]
enum MapAction {
    /// evaluate a single transform against a json value, for iterating on a
    /// map spec's user-defined transforms without an inventory or backend.
    Transform {
        /// map specification carrying the transforms block.
        #[arg(long)]
        spec: PathBuf,
        /// transform name (user-defined or built-in).
        name: String,
        /// json-encoded input value, e.g. '"nxos"'.
        value: String,
        /// json-encoded extra literal arguments.
        args: Vec<String>,
    },
}

/// eof is not an answer: `read_line` returns `Ok(0)` leaving the line empty,
/// which would read as a decline nobody gave.
fn confirm(description: &str) -> Result<bool> {
    use std::io::{self, Write};
    let mut stdout = io::stdout();
    write!(stdout, "{description}? [y/N] ")?;
    stdout.flush()?;
    let mut input = String::new();
    if io::stdin().read_line(&mut input)? == 0 {
        return Err(anyhow!(
            "stdin ended before `{description}` was answered; drop --interactive \
             to apply the whole plan non-interactively"
        ));
    }
    Ok(matches!(input.trim().to_lowercase().as_str(), "y" | "yes"))
}

/// whether the planner should emit delete ops (objects present on the backend
/// but not declared in intent).
///
/// `--report` never applies the plan, so it forces delete-detection on purely to
/// populate the drift report's `extra` category. without this, the documented
/// `plan ... --report` invocation would silently never surface unmanaged backend
/// objects, regardless of `--allow-delete`. non-report paths are unchanged and
/// remain governed solely by `--allow-delete`.
fn should_detect_deletes(allow_delete: bool, report: bool) -> bool {
    allow_delete || report
}

/// a preview the backend could not answer must not sink the read-only plan, so
/// it is reported and planning goes on. a schema the backend says it will
/// reject fails the plan here rather than the apply.
fn schema_preview_failure(err: anyhow::Error) -> Result<()> {
    let rejected = err.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<AdapterApplyError>(),
            Some(AdapterApplyError::SchemaMismatch { .. })
        )
    });
    if rejected {
        return Err(err.context("schema preview: the backend will reject this schema"));
    }
    eprintln!("schema preview failed: {err:#}");
    Ok(())
}

/// how a `plan` run holds the state lock. a run that saves nothing needs no more
/// than a reader's share; `--provision` writes backend schema, so it is not one.
fn state_lock_for_plan(report: bool, dry_run: bool, provision: bool) -> StateLock {
    if (report || dry_run) && !provision {
        StateLock::Shared
    } else {
        StateLock::Exclusive
    }
}

/// the `-o`/`--output` path a command will write, if any. the one place that
/// knows, so every write site is preflighted by construction; matching
/// exhaustively means a new *variant* has to answer this. a new `-o` on an
/// existing variant does not: `..` absorbs it silently, so it has to be bound
/// here by hand.
fn output_path(command: &Command) -> Option<&Path> {
    match command {
        Command::Validate { output, .. }
        | Command::Plan { output, .. }
        | Command::Apply { output, .. } => output.as_deref(),
        // the transform subcommand prints to stdout and writes no file
        Command::Map {
            action: Some(_), ..
        } => None,
        Command::Map { output, .. } => output.as_deref(),
        Command::Import { output, .. } => Some(output),
        // `install` writes into a directory it creates rather than to a named
        // output file, and it reports the path it wrote; the other two print
        Command::Skill { .. } => None,
        Command::Completion { .. } | Command::Version { .. } => None,
    }
}

pub(crate) async fn run(cli: Cli, config: AppConfig) -> Result<ExitCode> {
    // before anything expensive: a command that writes an output file pays for a
    // load, a backend observation or an apply first, so a bad -o must not surface
    // at the write. the write path recreates what the probe removed.
    if let Some(output) = output_path(&cli.command) {
        io::preflight_output_path(output)?;
    }
    match cli.command {
        Command::Validate { file, output } => {
            // the only command that loads without the loader's own validation
            // gate: it reports the errors rather than failing on the load, which
            // is what leaves a report to write.
            let inventory = load_inventory_unvalidated(&file)?;
            let report = alembic_engine::validate(&inventory);
            let located = report.clone().located(&inventory.objects);
            // written on both outcomes: a ci gate wants an artifact either way,
            // and an absent file would be indistinguishable from a crash.
            if let Some(output) = &output {
                write_validation_report(output, &located)?;
                announce_written(output, "validation report")?;
            }
            // after the write, so `ok` means the whole command succeeded
            if located.errors.is_empty() {
                println!("ok");
            }
            // the human half stays the loader's own error, verbatim
            alembic_engine::report_to_result_with_sources(report, &inventory.objects)?;
        }
        Command::Plan {
            file,
            output,
            backend,
            backend_config,
            provision,
            dry_run,
            report,
            allow_delete,
            no_adopt,
        } => {
            let inventory = load_inventory(&file)?;
            let plugins = search_for_plugins(&config)?;
            let (backend, backend_identity) =
                create_backend(&plugins, backend.as_deref(), backend_config)?;
            let (mut state, state_context) = load_state_with_context(
                state_lock_for_plan(report, dry_run, provision),
                &backend_identity,
            )
            .await?;
            print_state_context(&state_context);
            // a drift report asserts what the backend holds; one that observes
            // nothing would report every declared object absent, so refuse it
            // before provisioning or a backend read or write.
            if report {
                guard_drift_report(&backend)?;
            }
            // read-only schema preview: what apply's ensure_schema would provision,
            // writing nothing. skipped when --provision actually provisions now, and
            // for a read-only backend, which cannot provision schema at all. all
            // preview output goes to stderr so it never pollutes a --dry-run/--report
            // stdout; the machine-readable copy rides in the plan's schema_preview.
            let mut schema_preview = None;
            if provision {
                let emitter = backend.emitter()?;
                // provisioning can delete custom object types/fields the inventory
                // no longer declares; gate it behind --allow-delete like apply,
                // checking the read-only preview before writing schema.
                if !allow_delete {
                    guard_schema_provisioning(
                        emitter.preview_schema(&inventory.schema).await?,
                        allow_delete,
                    )?;
                }
                let provision_report = emitter.ensure_schema(&inventory.schema).await?;
                if !provision_report.is_empty() {
                    println!("provision: {provision_report}");
                    for (label, name) in provision_report.named_changes(Tense::Past) {
                        println!("  {label} {name}");
                    }
                }
            } else if let Ok(emitter) = backend.emitter() {
                match emitter.preview_schema(&inventory.schema).await {
                    Ok(Some(report)) => {
                        if !report.is_empty() {
                            eprintln!("schema preview: {}", report.summary(Tense::Would));
                            for (label, name) in report.named_changes(Tense::Would) {
                                eprintln!("  {label} {name}");
                            }
                        }
                        schema_preview = Some(report);
                    }
                    Ok(None) => eprintln!("schema preview: unavailable for this backend"),
                    Err(err) => schema_preview_failure(err)?,
                }
            }

            let (mut plan, bootstrap) = if matches!(&backend, Backend::Emitter(_)) {
                // write-only backend: it cannot observe existing state, so plan
                // every declared object as a create rather than failing to observe.
                (plan_write_only(&inventory, &state)?, Default::default())
            } else {
                build_plan(
                    backend.observer()?,
                    &inventory,
                    &mut state,
                    should_detect_deletes(allow_delete, report),
                    !no_adopt,
                )
                .await?
            };
            plan.schema_preview = schema_preview;
            plan.effects = backend.effects();
            if let Some(summary) = &mut plan.summary {
                summary.state = Some(state_context);
            }
            // identity memory changed: say so before anything persists it.
            print_bootstrap(&bootstrap);
            if report {
                // read-only: describe desired-vs-observed and exit without
                // writing a plan file or saving state.
                let drift = DriftReport::from_plan(&plan).with_bootstrap(&bootstrap);
                println!("{drift}");
                // the machine-readable half of the same report: a drift document,
                // never a plan, and still no state save
                if let Some(output) = &output {
                    write_drift_report(output, &drift)?;
                    println!();
                    announce_written(output, "drift report")?;
                }
                if !drift.is_empty() {
                    return Ok(ExitCode::from(exit::DRIFT));
                }
            } else if dry_run {
                let raw = serde_json::to_string_pretty(&plan)?;
                println!("{raw}");
            } else {
                let Some(output) = output else {
                    return Err(anyhow!("--output is required unless --report or --dry-run"));
                };
                write_plan(&output, &plan)?;
                state.save_async().await?;
                // human-readable, per-op view of what apply would do (see before
                // write); the machine-readable copy is the written plan file.
                println!("{}", render_plan(&plan));
                println!();
                announce_written(&output, "plan")?;
            }
        }
        Command::Apply {
            plan,
            output,
            backend,
            backend_config,
            allow_delete,
            interactive,
            only,
            only_file,
            no_stale_check,
        } => {
            if interactive && plan == Path::new("-") {
                return Err(InputError::Usage(
                    "--interactive cannot be used with --plan -: stdin is already used for the plan"
                        .to_string(),
                )
                .into());
            }
            let only = read_only_uids(only, only_file.as_deref())?;
            let plugins = search_for_plugins(&config)?;
            let (backend, backend_identity) =
                create_backend(&plugins, backend.as_deref(), backend_config)?;
            let (mut state, state_context) =
                load_state_with_context(StateLock::Exclusive, &backend_identity).await?;
            print_state_context(&state_context);
            // reject a backend that cannot apply before reading the plan or prompting
            backend.emitter()?;
            let plan = read_plan(&plan)?;

            let plan = if interactive {
                if !allow_delete && plan.ops.iter().any(|op| matches!(op, Op::Delete { .. })) {
                    return Err(anyhow!(
                        "plan contains delete operations; re-run with --allow-delete"
                    ));
                }
                let ordered = alembic_engine::sort_ops_for_apply(&plan.ops, &plan.schema);
                let mut approved = Vec::new();
                for op in ordered {
                    let description = match &op {
                        Op::Create {
                            type_name, desired, ..
                        } => format!(
                            "create {} {}",
                            type_name,
                            alembic_core::key_string(&desired.key)
                        ),
                        Op::Update {
                            type_name, desired, ..
                        } => format!(
                            "update {} {}",
                            type_name,
                            alembic_core::key_string(&desired.key)
                        ),
                        Op::Delete { type_name, key, .. } => {
                            format!("delete {} {}", type_name, alembic_core::key_string(key))
                        }
                    };
                    if confirm(&description)? {
                        approved.push(op);
                    }
                }
                Plan {
                    schema: plan.schema,
                    ops: approved,
                    summary: None,
                    schema_preview: None,
                    effects: plan.effects,
                    adopt_by_key: plan.adopt_by_key,
                }
            } else {
                plan
            };
            let (plan, skipped) = match &only {
                Some(only) => {
                    let (selected, skipped) = select_ops(&plan.ops, &plan.schema, only)?;
                    let plan = Plan {
                        ops: selected,
                        summary: None,
                        schema_preview: None,
                        ..plan
                    };
                    (plan, skipped.iter().map(SkippedOp::from).collect())
                }
                None => (plan, Vec::new()),
            };

            // after any selection, so only what will be written is checked
            if !no_stale_check {
                guard_stale_plan(&backend, &plan, &state).await?;
            }
            let report = apply_plan(&backend, &plan, &mut state, allow_delete).await?;
            state.save_async().await?;
            print_apply_report(&report, &plan);
            if !skipped.is_empty() {
                println!("skipped {} operations not named by --only", skipped.len());
            }
            // machine-readable record of what this run wrote, on the success
            // path only: state.json is cumulative and the journal is gone by now.
            if let Some(output) = output {
                write_apply_report(&output, &report, &skipped)?;
                announce_written(&output, "apply report")?;
            }
        }
        Command::Map {
            action,
            file,
            spec,
            output,
        } => match action {
            Some(MapAction::Transform {
                spec,
                name,
                value,
                args,
            }) => {
                // file/spec/output are rejected against this subcommand at parse
                // time (args_conflicts_with_subcommands), so they are None here
                let spec = alembic_engine::load_map_spec(&spec)?;
                let parse_json = |label: &str, raw: &str| -> Result<serde_json::Value> {
                    serde_json::from_str(raw).map_err(|err| {
                        anyhow!(
                            "{label} is not valid json: {err}\n\
                             hint: string values need json quoting, e.g. '\"{raw}\"'"
                        )
                    })
                };
                let value = parse_json("value", &value)?;
                let args = args
                    .iter()
                    .map(|arg| parse_json(&format!("argument {arg}"), arg))
                    .collect::<Result<Vec<serde_json::Value>>>()?;
                let result = alembic_engine::eval_map_transform(&spec, &name, &value, &args)?;
                println!("{}", serde_json::to_string(&result)?);
            }
            None => {
                let (Some(file), Some(spec), Some(output)) = (file, spec, output) else {
                    return Err(InputError::Usage(
                        "alembic map requires -f, --spec, and -o (or the transform subcommand)"
                            .to_string(),
                    )
                    .into());
                };
                let input = load_inventory(&file)?;
                let spec = alembic_engine::load_map_spec(&spec)?;
                let inventory = alembic_engine::compile_map(&input, &spec)?;
                write_inventory(&output, &inventory)?;
                announce_written(&output, "ir")?;
            }
        },
        Command::Import {
            output,
            file,
            backend,
            backend_config,
            stateless,
        } => {
            // observe live backend state into ir; the inventory's schema selects
            // which types to observe.
            let inventory = load_inventory(&file)?;
            let plugins = search_for_plugins(&config)?;
            let (backend, backend_identity) =
                create_backend(&plugins, backend.as_deref(), backend_config)?;
            // state-first import: objects the state already binds keep their
            // uids, so identity survives backend-side renames. --stateless
            // drops the memory and mints value identity from each (type, key).
            let state = if stateless {
                StateStore::new(None, StateData::default())
            } else {
                load_state(StateLock::Shared, &backend_identity).await?
            };
            let types: Vec<TypeName> = inventory.schema.types.keys().map(TypeName::new).collect();
            let report = alembic_engine::import_inventory(
                backend.observer()?,
                &inventory.schema,
                &types,
                &state,
            )
            .await?;
            write_inventory(&output, &report.inventory)?;
            announce_written(&output, "inventory")?;
        }
        // no backend, no state, no inventory: the text is in the binary
        Command::Skill { action } => match action {
            SkillAction::List => skill::list(),
            SkillAction::Show { name } => skill::show(name.as_deref())?,
            SkillAction::Install { name, dir, force } => {
                let path = skill::install(name.as_deref(), &dir, force)?;
                println!("skill written to {}", path.display());
            }
        },
        Command::Completion { shell } => {
            let mut command = Cli::command();
            let name = command.get_name().to_string();
            generate(shell, &mut command, name, &mut std::io::stdout());
        }
        Command::Version { json } => version::print(json)?,
    }

    Ok(ExitCode::SUCCESS)
}

/// say what bootstrapping wrote into identity memory: adoptions bind a
/// declared uid to an existing backend object, supersedes move a backend id
/// off the uid it answered to. a plan may persist both, so neither is silent.
/// all of it goes to stderr, like the schema preview: `--dry-run` promises raw
/// plan json on stdout and `--report` a drift summary, and the machine-readable
/// copy rides in the drift report's `adopted`/`superseded`.
fn print_bootstrap(report: &alembic_engine::BootstrapReport) {
    const MAX_LISTED: usize = 50;
    if !report.adoptions.is_empty() {
        eprintln!(
            "adopted {} existing object(s) by key:",
            report.adoptions.len()
        );
        for adoption in report.adoptions.iter().take(MAX_LISTED) {
            eprintln!(
                "  {} {} -> backend id {}",
                adoption.type_name,
                alembic_core::key_string(&adoption.key),
                adoption.backend_id
            );
        }
        if report.adoptions.len() > MAX_LISTED {
            eprintln!("  ... and {} more", report.adoptions.len() - MAX_LISTED);
        }
    }
    for superseded in &report.superseded {
        eprintln!(
            "superseded: {} backend id {} now answers to {} (was {})",
            superseded.type_name, superseded.backend_id, superseded.by, superseded.superseded
        );
    }
}

fn print_apply_report(report: &ApplyReport, plan: &Plan) {
    print_apply_adoptions(report, plan);
    if !report.provision.is_empty() {
        println!("provision: {}", report.provision);
        for (label, name) in report.provision.named_changes(Tense::Past) {
            println!("  {label} {name}");
        }
    }
    if let Some(previously_applied_count) = report.previously_applied_count {
        println!(
            "applied {} operations (after resuming, had previously applied {} operations)",
            report.applied.len(),
            previously_applied_count
        );
    } else {
        println!("applied {} operations", report.applied.len());
    }
}

/// creates that met a same-key object and bound it, which the plan allowed; to
/// stderr in `print_bootstrap`'s shape, and `adopted` in the apply report.
fn print_apply_adoptions(report: &ApplyReport, plan: &Plan) {
    for line in apply_adoption_lines(report, plan) {
        eprintln!("{line}");
    }
}

fn apply_adoption_lines(report: &ApplyReport, plan: &Plan) -> Vec<String> {
    let adopted: Vec<_> = report.applied.iter().filter(|op| op.adopted).collect();
    if adopted.is_empty() {
        return Vec::new();
    }
    let mut lines = vec![format!(
        "adopted {} existing object(s) by key at apply:",
        adopted.len()
    )];
    for applied in adopted {
        let key = plan
            .ops
            .iter()
            .find_map(|op| match op {
                Op::Create { uid, desired, .. } if *uid == applied.uid => {
                    Some(alembic_core::key_string(&desired.key))
                }
                _ => None,
            })
            .unwrap_or_else(|| applied.uid.to_string());
        let backend_id = applied
            .backend_id
            .as_ref()
            .map_or_else(|| "unknown".to_string(), ToString::to_string);
        lines.push(format!(
            "  {} {} -> backend id {}",
            applied.type_name, key, backend_id
        ));
    }
    lines
}

/// the uids `--only` and `--only-file` name together, or `None` when neither was
/// given. an empty selection is refused rather than read as "apply nothing".
fn read_only_uids(only: Vec<Uid>, only_file: Option<&Path>) -> Result<Option<BTreeSet<Uid>>> {
    let mut uids: BTreeSet<Uid> = only.into_iter().collect();
    if let Some(path) = only_file {
        let raw = fs::read_to_string(path)
            .with_context(|| InputError::Usage(format!("read --only-file: {}", path.display())))?;
        for word in raw.split_whitespace() {
            let uid = Uid::parse_str(word).with_context(|| {
                InputError::Usage(format!("--only-file {}: not a uid: {word}", path.display()))
            })?;
            uids.insert(uid);
        }
        if uids.is_empty() {
            return Err(
                InputError::Usage(format!("--only-file {} names no uids", path.display())).into(),
            );
        }
    }
    Ok((!uids.is_empty()).then_some(uids))
}

fn search_for_plugins(config: &AppConfig) -> Result<Vec<Plugin>> {
    let dir_contents = match fs::read_dir(&config.plugins_dir) {
        Ok(contents) => contents,
        // the default `./plugins` is usually not there, which is not an error;
        // a directory that is there but unreadable is.
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            tracing::debug!("plugin dir '{}' not found", config.plugins_dir.display());
            return Ok(Vec::new());
        }
        Err(err) => {
            return Err(err)
                .with_context(|| format!("read plugin dir {}", config.plugins_dir.display()))
        }
    };

    // an entry that fails to yield would drop that plugin as silently as the
    // whole directory used to.
    let entries = dir_contents
        .collect::<std::io::Result<Vec<_>>>()
        .with_context(|| format!("read plugin dir {}", config.plugins_dir.display()))?;

    Ok(entries
        .into_iter()
        .filter(|e| {
            e.path()
                .extension()
                .and_then(|s| s.to_str())
                .map(|s| s.to_lowercase() == "yaml" || s.to_lowercase() == "yml")
                .unwrap_or(false)
        })
        .filter_map(|e| {
            let path = e.path();
            let name = path.file_stem().and_then(|s| s.to_str())?;
            if name.is_empty() {
                return None;
            }
            Some(Plugin {
                name: name.to_string().to_lowercase(),
                path: e.path(),
            })
        })
        .collect())
}

#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;
