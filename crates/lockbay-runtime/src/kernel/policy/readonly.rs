use super::super::command_inspect::is_mutating_command;
use lockbay_core::{CommandRisk, review_command};

/// 只读角色白名单：仅当命令可解析、非变更且命中明确只读工具/子命令时才允许。
pub(super) fn is_explicit_read_only_command(command: &str) -> bool {
    let CommandRisk::Inspect(words) = review_command(command) else {
        return false;
    };
    if words.is_empty() || is_mutating_command(&words) {
        return false;
    }
    // 只接受无包装器、环境前缀、引号拼接或展开的简单词。
    if !command
        .chars()
        .all(|c| c.is_alphanumeric() || " ._/:=-,@+".contains(c))
        || !command
            .split_ascii_whitespace()
            .eq(words.iter().map(String::as_str))
    {
        return false;
    }
    let head = words[0].strip_suffix(".exe").unwrap_or(&words[0]);
    let args = &words[1..];
    let flags: &[&str] = match head {
        "git" => return read_only_git(args),
        "ls" | "dir" => &["-a", "-l", "-la", "-al", "-lh", "-lah", "-h", "-R"],
        "cat" | "head" | "tail" => &["-n", "-b"],
        "grep" | "rg" => &[
            "-n",
            "-i",
            "-r",
            "-R",
            "-l",
            "-F",
            "-v",
            "-w",
            "--files",
            "--line-number",
        ],
        "wc" => &["-l", "-w", "-c"],
        "du" => &["-s", "-h", "-sh"],
        "type" | "pwd" | "echo" | "stat" | "file" => &[],
        _ => return false,
    };
    args.iter()
        .all(|a| !a.starts_with('-') || a == "--" || flags.contains(&a.as_str()))
}

fn read_only_git(args: &[String]) -> bool {
    let args = match args {
        [flag, path, rest @ ..] if flag == "-C" && !path.starts_with('-') => rest,
        _ => args,
    };
    let Some((sub, rest)) = args.split_first() else {
        return false;
    };
    match sub.as_str() {
        "status" | "diff" | "log" | "show" | "rev-parse" | "ls-files" | "ls-tree" | "cat-file"
        | "grep" | "blame" | "describe" | "shortlog" | "rev-list" | "merge-base" | "name-rev"
        | "for-each-ref" => rest.iter().all(|a| {
            !a.starts_with('-')
                || matches!(
                    a.as_str(),
                    "--" | "--stat"
                        | "--short"
                        | "--oneline"
                        | "--name-only"
                        | "--name-status"
                        | "--cached"
                        | "--staged"
                        | "--no-color"
                        | "--no-ext-diff"
                        | "--no-textconv"
                        | "--porcelain"
                        | "--show-toplevel"
                        | "--abbrev-ref"
                        | "--verify"
                        | "--all"
                        | "--graph"
                        | "--decorate"
                        | "--tags"
                        | "--count"
                        | "-s"
                        | "-n"
                        | "-p"
                        | "-r"
                        | "-l"
                        | "-b"
                )
                || (sub == "log" && a[1..].parse::<u32>().is_ok())
        }),
        "branch" => rest.iter().all(|arg| {
            matches!(
                arg.as_str(),
                "-a" | "-r"
                    | "--all"
                    | "--remotes"
                    | "--show-current"
                    | "--list"
                    | "-v"
                    | "-vv"
                    | "--verbose"
            )
        }),
        "reflog" => rest.is_empty() || (rest.len() == 1 && rest[0] == "show"),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_read_only_allowlist_accepts_reads_and_blocks_mutation_or_unknowns() {
        for command in [
            "git status",
            "git diff --stat",
            "git log -5",
            "git show HEAD",
            "git -C src status",
            "git branch -a",
            "ls -la",
            "cat README.md",
            "grep -n foo src/lib.rs",
            "rg pattern src",
            "pwd",
            "echo hello",
        ] {
            assert!(
                is_explicit_read_only_command(command),
                "expected explicit read-only allow: {command}"
            );
        }
        for command in [
            "rm src/lib.rs",
            "git commit -m change",
            "git push origin main",
            "git branch new-branch",
            "git tag v1",
            "git diff --output=patch.diff",
            "git clean -fd",
            "echo hi > out.txt",
            "ls > listing.txt",
            "sudo ls",
            "python -c print(1)",
            "python script.py",
            "find . -delete",
            "sed -i s/a/b/ file.txt",
            "cat a; id",
            "cargo test",
            "git -c core.pager=x status",
            "git -cfoo.bar=x diff",
            "git diff --ext-diff",
            "git diff --textconv",
            "git log --out=file",
            "git grep --open-files-in-pager",
            "git status && id",
            "ls | cat",
            "cat $(id)",
            "echo hi\nrm x",
            "find . -exec id",
            "rg --pre=sh pattern",
            "file -C",
            "./git status",
            "env ls",
            "git diff --ou''tput=x",
        ] {
            assert!(
                !is_explicit_read_only_command(command),
                "expected hard block: {command}"
            );
        }
    }
}
