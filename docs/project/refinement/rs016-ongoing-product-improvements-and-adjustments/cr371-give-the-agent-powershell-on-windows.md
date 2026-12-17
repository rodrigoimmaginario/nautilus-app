[< RS016](index.md)

# CR371: Give the Agent PowerShell on Windows

**Status:** in_progress 2026-12-16; shipped in alpha.42 (merged into the release as `ad8f97c7`); closes when a Conversation created before the change has run on Windows
**Driver:** Navigator (validates on a Windows machine); the agent builds
**Requested:** on 2026-12-16, in this Journey, from a Windows user's report that the agent's `bash` tool fails with `execvpe(/bin/bash) failed: No such file or directory`. The Navigator turned it from a support answer into a product change: "Vamos tratar isso não como um pedido de suporte que precisa ser respondido, mas como uma mudança necessária para usuários windows em geral." The proposal below was confirmed the same day: "ok, confirmo seguirmos o caminho proposto."

## Friction

On Windows the app embeds Node, the Core and Pi, but not the shell the agent acts with. Pi's `bash` tool takes whatever the machine has, so the same build is three different products:

- **Git for Windows installed:** Pi finds `%ProgramFiles%\Git\bin\bash.exe` and everything works (issue #43, first half).
- **No Git, no WSL:** every command answers "No bash shell found", and the agent goes on with the file tools and says the work is done (issue #43, second half, Start and set up in a clean Windows Sandbox).
- **No Git, WSL installed without a distribution:** Pi falls back to the legacy `bash.exe` in `System32`, the WSL launcher, which fails with `execvpe(/bin/bash)` (the report of 2026-12-16). With a distribution, it would run, but inside Linux, away from the Journey's folder. Not observed.

Git for Windows is therefore an unstated requirement of the product, and Start and set up, which runs `mirror` through the shell, breaks on the machines that lack it.

## Read in the Code (2026-12-16), Not Run

- Pi 1.4.0 resolves bash on Windows in this order (`dist/bundle/chunks/chunk-RISAW7OQ.js`, `getShellConfig`; `docs/windows.md`): `shellPath`, Git Bash under both `Program Files`, then `bash.exe` found by `where` on the process `PATH`. A path equal to `%SystemRoot%\System32\bash.exe` is treated as the legacy WSL launcher and fed over stdin.
- A turn's `PATH` is the app's own list (`RuntimeChannelProfile::apply_to_command` in `src-tauri/src/runtime_channel.rs`), never the person's, and on Windows it ends with `System32`, `%SystemRoot%`, `Wbem` and `WindowsPowerShell\v1.0` (`system_tool_directories` in `src-tauri/src/platform.rs`). That is how the WSL launcher is found.
- Pi 1.4.0 ships an optional `powershell` tool (`getPowerShellConfig`, same chunk): `pwsh.exe` on `PATH`, then `%ProgramFiles%\PowerShell\7\pwsh.exe`, then `powershell.exe` on `PATH`, then `%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe`, always with `-NoProfile -NonInteractive -ExecutionPolicy Bypass -Command`. Windows PowerShell is on every Windows machine and already on the turn's `PATH`.
- `mediated_turn_flags` (`src-tauri/src/main.rs`) gives a mediated turn `--no-approve --no-extensions` and the named extensions. No turn passes `--tools`; only the provisioning, title and other helper runs pass `--no-tools`.
- Pi restores a resumed session's tools from its transcript (`_restoreToolsFromTranscript` in `dist/core/agent-session.js`), and `--tools` entries of the `+name`/`-name` form are applied on top of the restored set (`usesDefaultTools` and `defaultToolModifiers` in `dist/core/sdk.js`). The Nautilus always resumes the Conversation's session file, so a `defaultTools` change in `~/.pi/agent/settings.json` reaches only a new Conversation. That is the likely reason the user's settings change had no effect.
- The embedded launchers are `mirror-host/bin/mirror` (POSIX) and `mirror-host/bin/mirror.cmd` (cmd and PowerShell), and the launcher folder comes first on the turn's `PATH` (CV-017.DS-002.TS-2), so `mirror …` resolves to `mirror.cmd` from PowerShell.
- The working folder is already native: a turn runs in the Journey's folder (CR176). What breaks it in the report is the WSL launcher, not the app.

## What Is Wanted (decided 2026-12-16)

On Windows, every mediated turn passes `--tools -bash,+powershell`. The agent's shell becomes the one Windows guarantees, on every machine, whether Git for Windows is installed or not. The modifier form keeps the rest of the person's tool selection (`defaultTools`, MCP, `codemode`) and applies to Conversations that already exist, which `defaultTools` cannot do.

The choice is one product for every Windows machine, not PowerShell only where Git Bash is missing. A conditional switch would leave the build meaning different things on different machines, which is the friction itself. The conditional form stays the fallback if the measurement below shows that PowerShell turns are clearly worse where Git Bash works today.

macOS and Linux do not change. Compaction, titles and the helper runs, which call no tools, do not change.

**Amended 2026-12-17**, by the measurement this section asked for (see "Measured Where Git Bash Works" below): where Git Bash is where Pi looks for it first, the turn passes `--tools +bash,+powershell`. The agent keeps bash and gains PowerShell. Where it is not, the turn is as decided above.

## Consequences

- Git for Windows stops being a requirement. The README and the Windows guides that name it, if any, say so.
- Issue #43 is resolved at its root: the shell Start and set up needs is always there. The warning #43 asked for, before sending, is no longer needed for the shell.
- The first turn of an existing Conversation after the change misses the provider's prompt cache once, because the tool declarations are part of the prompt's prefix.
- A user whose own settings already replace `bash` with `powershell` sees no difference.

## Verify Before Building

- A real mediated turn with the `powershell` tool in the Nautilus: the tool's calls and results render in the chat as `bash` ones do (no special case for `bash` was found in `src/`, but the screen was not seen).
- The app's own Anthropic provider with this loadout. Its `SDK_TO_PI_TOOL_NAME` maps `bash` for the AskClaude path only; the provider path starts Claude Code with no tools of its own. Not run.
- Start and set up on PowerShell: `mirror identity set journey <slug> --file …` through `mirror.cmd`, and the icon step (headless Edge), which the agent wrote in bash syntax with Git Bash.
- Whether the briefings, prompts or agreements the app writes give the agent POSIX commands to run. Read only partially.
- Windows PowerShell 5.1 against `pwsh` 7: quoting, `&&`, encoding of the output (UTF-8 against the console code page).
- What Pi does when a resumed session's transcript names `bash` and the turn removes it: that the model is not left calling a tool that no longer exists.

## Acceptance

In a Windows machine with neither Git for Windows nor WSL, a new Journey's Start and set up completes: the briefing is written through `mirror`, the project files are filled, and the agent never says it lacked a shell. An existing Conversation, created before the change, runs its next turn with `powershell` and without `bash`. On a machine with Git for Windows, the same flow completes with `powershell` too. On macOS the turn's flags are unchanged, by test. Tests first, as in every behaviour change here.

## Falsifier

A Windows turn on a machine without Git Bash still declares `bash`; or a turn on a machine with Git Bash lacks `bash` or `powershell`; or a turn on a machine without Git or WSL fails to run `mirror`; or the agent's commands run outside the Journey's folder; or a macOS or Linux turn gains or loses a tool. Any of these reopens this CR.

## Decisions (2026-12-16)

- D1: the agent builds it and the Navigator validates it on a Windows machine.
- D2: it enters alpha.42 only if validated on Windows; if the run does not fit before the release, the release goes out without it.
- D3: the release note says that the first turn of an existing Conversation after the change misses the provider's prompt cache once.

## Built (2026-12-16)

- `windows_shell_tool_flags(windows: bool)` in `src-tauri/src/main.rs` returns `--tools -bash,+powershell` on Windows and nothing elsewhere. The mediated turn calls it with `cfg!(windows)` right after `mediated_turn_flags`, whose signature and tests do not change. The helper runs (titles, compaction, provisioning, the model catalog) keep `--no-tools`.
- Tests first: Windows gets the list; macOS and Linux get nothing; the turn is the one caller, right after its extensions. They failed before the function existed.
- Read in Pi 1.4.0, not run: `--tools` takes the next argument whatever it starts with (`dist/cli/args.js`), so `-bash,+powershell` is not read as another option; `getToolListError` (`dist/core/settings-manager.js`) accepts a list made only of `+name`/`-name` entries with exact names.
- The guides: only `docs/windows/manual-build.md` names Git for Windows, as a tool to build the app, not to use it, so it stays. No user guide speaks of a shell on Windows.

Nothing of this has run on Windows, and the checks of "Verify Before Building" are still open: they are what the run on Windows answers.

## Ran on Windows (2026-12-16)

On a Windows virtual machine (Windows PowerShell 5.1, build 26100, x64) with no Git for Windows and no `bash.exe` (only `wsl.exe` in `System32`), installing the CI's dev installer of this branch (`3edbf988`, workflow run 49891083746):
- A turn asked for a command ran `Get-Location` through `powershell`, in `C:\Users\<person>\Mirror Journeys\personal-growth`; the chat's tool card read `powershell · Get-Location | …  COMPLETED`, like a `bash` one.
- "Set up this Journey again…" wrote the briefing through `mirror identity set journey … --file` and read it back, created the five records, and converted the icon with headless Edge (1024×1024, 32-bit, transparent corners, as the agent reported; the folder was to be listed by the Navigator).

Not run: a Conversation created before the change (the case of the user whose report started this CR), the Claude provider, PowerShell 7, a machine with Git for Windows. Shipped in alpha.42 on the Navigator's word, who asked the reporting user to test the Conversation created before the change; the CR closes on that result.

## Measured Where Git Bash Works (2026-12-17)

On a Windows 11 machine with Git for Windows 2.54, Windows PowerShell 5.1 and no PowerShell 7, in daily use with the Nautilus across some fourteen Journeys. Measured by a contributor, on one machine.

**What the agents run there.** Ten days of that machine's sessions hold 11,208 calls of the `bash` tool. Classified by pattern, 93% are written in a way Windows PowerShell 5.1 does not run as bash does: Unix text tools in a pipe (`grep`, `head`, `cut`, `sed`: 62%), POSIX drive paths (`/c/…`: 58%), `VAR=value` and `export` (40%), `&&` and `||` (29%), heredocs (12%), a `.sh` script or bash itself (6%). The classification is by regular expression and counts a call once however many patterns it has; it says how the work is written, not how often a turn would fail.

**The same commands in each shell.** Thirty commands of those patterns, each started the way Pi starts its shell tool (same arguments, the UTF-8 output prefix, a turn's own `PATH`), in a folder with UTF-8 text in Portuguese:

| Shell | Did what bash does | Failed aloud | Exit 0, wrong result |
|---|---:|---:|---:|
| Git Bash | 30 | 0 | 0 |
| Windows PowerShell 5.1 | 2 | 24 | 4 |
| PowerShell 7.7.1 (portable, not through the app) | 7 | 20 | 3 |

The four that are wrong without an error in 5.1 are the ones that matter: `cat` of a UTF-8 file without a byte order mark shows mojibake; `>>` appends UTF-16LE into a UTF-8 file; `>` writes UTF-16LE with a byte order mark, which the next program reads as garbage; and `./script.sh` is handed to the `.sh` file association (Git for Windows registers Git Bash), which opens another window and returns nothing. PowerShell's own file commands have the same defaults: of `Get-Content`, `Add-Content`, `Set-Content`, `Out-File`, a `-replace` round trip and `Select-String` on that text, five were wrong in 5.1; the five that ran in 7 were right.

**An agent doing a small job.** In the dev app, one run each, a new Conversation: run the folder's `.sh` check, run the tests through the `grep` pipe its `AGENTS.md` names, append an accented line to a note, commit with a two-paragraph message.

| Build | claude-haiku-5-5 | gpt-6.3-astra |
|---|---|---|
| alpha.42 | 10 shell calls, 3 failed, 134 s | 7 calls, 0 failed, 79 s |
| alpha.42 with this amendment | 6 calls, 0 failed, 27 s | 4 calls, 0 failed, 44 s |

All four ended with the right result. Under alpha.42 both models reached for Git Bash from inside PowerShell on their own, by its full path, to run the script.

**Conversations that already existed.** A Conversation created before alpha.42 ran its next turn under alpha.42 with `powershell` and without `bash`: its session recorded `powershell` added and `bash` removed, and the turn worked. That is the case this CR was waiting on, on a machine with Git for Windows and with the app's Anthropic sign-in. Pi keeps inactive a tool a session once removed (`_restoreToolsFromTranscript`: "Removed tools stay inactive"), so the amendment names `+bash`: a Conversation that had run under alpha.42 recorded `bash` added again on its first turn with it.

**Start-up of one call**, median of twelve: Git Bash 354 ms, Windows PowerShell 945 ms.

Not run: this amendment on a machine without Git for Windows (the flags there are the ones alpha.42 ran with, by test), PowerShell 7 through the app, macOS and Linux (their flags are unchanged, by test).

## Built for the Amendment (2026-12-17)

- `windows_shell_tool_flags(windows, git_bash)` returns `--tools +bash,+powershell` when Git Bash is installed and `--tools -bash,+powershell` when it is not; nothing off Windows.
- `git_bash_candidates` names the two places Pi 1.4.0 looks before `PATH` (`Git\bin\bash.exe` under both Program Files). The WSL launcher in `System32`, which `PATH` would find, is not among them, so the machine of the report that started this CR keeps PowerShell alone.
- Tests first: a Windows turn without Git Bash is as before; one with it keeps bash and gains PowerShell; macOS and Linux get nothing either way; the candidates are those two.

## Not Done

- A shell of the app's own (a bundled bash or Git) is not considered: PowerShell is already on every machine.
- `!` commands typed by the person do not exist in the Nautilus; Pi's editor commands keep using bash, out of scope.
- A per-person switch back to bash is not part of this. If someone needs it, it is its own CR.
