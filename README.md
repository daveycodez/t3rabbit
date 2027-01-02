# T3Rabbit

Reviews your pull requests with the AI subscriptions you already use in [T3 Code](https://t3.codes), and asks the agent that wrote the code to check what it finds.

*An independent community project. Not affiliated with or endorsed by T3 Tools, Inc. or CodeRabbit.*

> [!WARNING]
> This is early. It has only been tried on small test PRs, and so far it expects one person's setup. The [open issues](https://github.com/daveycodez/t3rabbit/issues) list what has to change before others can use it.

## What it does

1. You or your agent open a PR, or push to one.
2. A second model reviews it. It isn't the model that wrote the code, if T3Rabbit can tell which one did. You can have [several](#reviewers) review it at the same time.
3. Where posting is enabled, T3Rabbit comments on the changed line or the same file. If neither works, it gives the location in the review body. Your agent answers those findings in T3, where T3Rabbit tracks the response.
4. The agent that wrote the PR checks each finding against the code. It makes the smallest safe fix and checks that it works, or replies with why it disagrees.
5. The next push gets reviewed too, and T3Rabbit resolves what is fixed.

Reviewers look for real bugs, broken callers and changes that miss the point of the PR. They also flag code and tests the PR can do without. To ask for a test, they have to say what could break and why the checks you have would miss it.

General reviewers reconstruct the goal, exclusions and available checks. They trace the main use case from a real caller through defaults and supported settings, including assumptions in passing mocks. A broken promise blocks the change. An inferred goal alone cannot establish a requirement. They compare the caller’s outcome with the base and the previous reviewed head when available. They group examples by cause and recheck open findings under their original IDs. Different wording alone creates no new requirement. A scripted reproduction shows that a problem can occur. Reviewers need separate evidence of frequency and new evidence of greater harm to raise the severity of a repeated finding. On later pushes they can follow unchanged code, but new findings must come from the change.

For trusted automatic reviews of your own PRs, T3Rabbit can select up to five statements from the PR description, commit subjects and changed documentation. In the unique local creator thread it matches human requests and corrections, plus assignments and corrections from the original manager if its opening message identifies the same repo. It skips unrelated numbered paragraphs and stops at a switch to another PR. A replacement assignment tied to a same-repo issue can name the old PR to exclude it. Only the redundant owner/repository name on the T3 link can differ in ASCII letter case. The canonical PR URL, number, branch names and stable identities must match. It checks the local thread database in read-only mode for a unique creator before and after selection. It reads up to four pages, with at most 20,000 characters per item. Only the selected repository text goes to the general reviewers. The private run records the selection result and which lookup timed out or failed. Conversation text, search terms and message metadata stay out of the review. This needs a direct local creator link, matching account, repository, branch and commit, and a complete history of pushes by you. Description edits must also be verifiably yours. If any check fails or the four-second lookup times out, the review goes ahead without this context. It uses the same reviewer turns.

When a change affects a rule, the general reviewer and the author compare the merge base, previous reviewed commit and current commit. They follow a real caller and check the intended case, its opposite, near misses and relevant combinations, synonyms and clause boundaries. A tool reproduction and an observed model response are different evidence. Proposed corrections must pass the relevant examples or be marked unverified.

On your trusted PRs, T3Rabbit keeps up to 16 compact, synthetic examples marked safe by general reviewers. Related variants share a rule name. Resolved examples stay available on later pushes, including manual ones. General reviewers see this history as test data. The author gets applicable examples and a reminder to simplify the rule or choose a narrow fallback if fixes keep causing regressions. T3Rabbit keeps the history out of GitHub, issue drafts, requester reports and specialist prompts.

Demonstrated broken intent, deletion of protected items, data loss, user-impact regressions and serious harm are major. Minor findings have limited real impact. Reviewers skip nits. A failure of the PR’s explicit promise matters even if the base also failed. Unrelated unchanged bugs are handled separately.

General and security reviewers report what they ran, where they ran it and what blocked verification. When a check fails or a reviewer is blocked, the report groups observations by suite and revision, identifies results reported by the author, and includes available CI checks for that exact commit. One reviewer can run a suite that another couldn't. A missing result never counts as a pass. These observations go privately to the trusted author thread. The owner must reconcile them before reporting readiness, including after a pause. They stay out of GitHub, issue proposals, other requesters’ reports and finding comparisons. Read-only reviewers can trace the code but cannot run tests.

The agent checks severity and impact against your request and the current code. It verifies the affected workflow and each fix, then returns evidence and any gaps for each finding. T3Rabbit assigns IDs such as `F1` and keeps them on reminders. A held item stays private and separate from a disagreement. For a missing or unclear private answer or an unconfirmed push, T3Rabbit can ask once for status alone. If that fails, it flags the blocker privately. A claim that no change is needed goes back to the reviewer.

Before fixing, the agent records `git diff --shortstat` against the PR's merge base. It compares against the same base after each batch and before pushing. It separates review fixes from work you requested. Meaningful growth from fixes, a scope expansion or a choice only you can make puts the affected edits on hold. T3Rabbit shows you the evidence and the smallest safe alternative.

**A pause normally applies to one finding.** If a fix needs a decision, other fixes can proceed. A dispute also leaves unrelated work alone. T3Rabbit pauses the whole batch when growth or scope affects it all, when it can't establish review history, or before a fifth automatic fix cycle.

Each commit counts once when a fix request reaches the author, even if the turn ends without a usable answer. If a push supersedes the whole request before work starts, the agent returns `head moved` for each untouched finding. T3Rabbit checks the current commit on GitHub. A complete no-op (`head moved` or `no commit needed` for every finding) on a confirmed newer head spends no cycle only if the local first turn’s record shows a successful PR read and no tools other than tool discovery, PR reads and submitting the answer. Automatic checkpoints do not count as work. Missing records, retries and linked-device turns count conservatively. The findings stay open for recheck. Mixed or uncertain attempts still count. Reviews without that work, repeated replies and retries don't spend another round. Every eligible push still gets reviewed. Resolved findings leave the hold. A fully covered clean review clears the holds, round count and size comparison. An incomplete review leaves them in place.

A paused PR still gets a start and a result for each reviewed push. The start says automatic fixes remain paused. After confirmed delivery to the same recipient, the next report details new, worsened, regressed and verified resolved findings and counts unchanged ones. The full report stays in the private copy. A missed handoff or a new recipient gets the full details. An unchanged result gives the remaining count and keeps the original pause notice valid for resuming. These notifications request a short summary in chat without tools during that turn. No reply is required.

**Who can see a pause reply?** T3Rabbit shares the direct exchange with eligible providers from the repo’s [general reviewer list](#reviewers), in order. This can be a different account or provider from the author’s. Changing the author thread’s model does not change that order.

**To continue**, reply in your own words in the local author thread after the pause notice. T3Rabbit interprets your meaning in context. Asking to lift the pause restarts ongoing fixes. A short agreement to a proposed edit normally asks your agent for one manual pass. The same agreement after an offer to resume automatic fixes can restart automation. When several PRs are linked, make the target clear. A correction takes precedence, while a later unrelated message leaves your decision intact.

A manual pass leaves the watch and automatic fix budget under T3Rabbit’s control. The agent checks that the open PR and local checkout still match the commit in the notice and asks before proceeding if it moved. Permission to resume never authorizes a merge.

**How a restart works.** The watcher looks for new direct web or mobile messages, including multiline replies. A separate workflow checks the owner, link, PR, current commit and confirmed delivery of all relevant notices. The first notice anchors a continuous pause, even as budget reports change. A later independent dispute needs fresh permission after its own notice. Its notice replaces a hold notice for that finding alone. Scheduled, inherited and forwarded messages, agent replies and GitHub comments cannot grant permission.

Once permission is clear, T3Rabbit can send the still-open paused findings on the current commit without another push or review. It checks again before delivery and starts the new four-cycle budget when the fix request reaches the author. Ambiguous requests leave fixes paused with a private explanation. Temporary failures retry automatically.

**Privacy and availability.** A fresh tool-free inference receives the direct human messages since the pause, up to 320 characters of immediately preceding assistant context per reply, linked repo names and PR numbers, and the kind of pause. The workflow stores decision metadata only. It does not copy the conversation into findings or GitHub. An attachment, truncated message or unverifiable run cuts off earlier permission. Later complete text replies can still restart fixes. Exchanges over 100 messages or 60,000 characters leave fixes paused.

T3Rabbit uses the first eligible general reviewer at low effort in a separate session. Codex must confirm a tool-free ephemeral session and a ChatGPT sign-in. Claude runs without session persistence or hooks. A synthetic turn checks its model and isolation before any conversation is sent. Native Antigravity cannot interpret replies, but authors using it can resume through another eligible reviewer. Windows, ambiguous accounts, custom gateways, extra launch arguments and provider environment overrides are unsupported.

If a service fails, T3Rabbit can try the next eligible reviewer within a 100-second budget. It retries later if services remain unavailable. A refusal, an invalid answer or ambiguity leaves work paused without asking another model. If no configured reviewer qualifies, T3Rabbit explains once and checks again when eligibility or human input changes.

What it posts on GitHub starts with a line like this:

> ![](https://raw.githubusercontent.com/daveycodez/t3rabbit/main/favicon.svg) **T3Rabbit** · AI review by GPT-6.3 Astra and Claude Opus 5.6

T3Rabbit confirms a posted reply URL before resolving a fixed finding. A retry can reuse the confirmed reply. Answers to replies say "AI reply by" there. Where no model is named, it says "Automated comment".

- **One comment shows how the PR stands:** It says what is still open, what is disputed and how much is fixed. T3Rabbit posts it with the first review, also when nothing is found, and edits it from then on. The "T3Rabbit" check gives the same public counts.
- **Replies.** The reviewer answers questions and weighs new evidence. It can insist once with evidence. On a second disagreement or an apparent decision from a shared account, T3Rabbit reports both sides privately and leaves the finding open. A push can still establish a fix. Earlier confirmed decisions remain specific to each finding.
- **Memory:** Reply "remember …" and it keeps to that in later PRs of the repo. "Forget that" takes it back.
- **Your agent hears when an automatic review starts** on your PR, once per commit for both full and read-only reviews. T3Rabbit withdraws a queued start when the review has a result, a newer review replaces it or the PR closes. A running turn is left alone. The notice links to the PR and commit, without the title, comments or reviewer text. It also covers the security review. The waiting thread gets a short verdict when the review is clean or the last dispute settles, even without a push. When fixes are active, the start notice asks the agent to wait for the review result before declaring the PR ready or stopping the watch. Read-only findings stay on disk. Agents get a generic notice without a file path.
- **Keeping your thread in Working.** During automatic full and read-only reviews of your own PRs, T3Rabbit tries to watch the directly linked local author thread until merge. Private repos are included. Public repos are off by default. To opt in, add `watchPublic: ["owner/repo"],` to your settings. The usual repo patterns apply. If visibility or settings change, T3Rabbit checks eligibility again.
- **After a fix or reply**, the agent should leave the PR pending and end its turn without polling until the new push is reviewed or a declined finding is settled. It should preview Markdown, push verified fixes and confirm GitHub returned the reply URL before resolving a fixed thread. Disputed threads stay open.
- **Watching can wake your agent.** Outside a pause, T3Rabbit normally switches its temporary watch back to checks. After a clean review, including when the last dispute is settled, it can end a local watch it created from scratch. It does so only if a fresh read confirms the same open PR and commit have no checks. This avoids waiting up to 15 minutes for CI that may never start. Existing checks watches return to checks, as do temporary watches if the read is inconclusive. It respects explicit merge watches, Unwatch, Stop and unlink. If T3Rabbit can verify that it ended the watch or that the author’s agent ended it while receiving a clean result, a trusted new push can restart it. Read-only reviews and retries of the same commit leave an ended watch off. If the evidence is missing or the link or watch changed, it leaves the watch off. Native T3 Code notifications can wake the agent with other people's comments, including after the switch to checks.
- **When the last automatic work pauses**, T3Rabbit tries to end the author thread's watch on that PR, including an earlier explicit watch for checks or merge. The PR stays linked. A new request, Stop, Unwatch or a changed link takes precedence. Each eligible trusted push during the pause brings the thread back to Working through the review, including specialist work and waits for usage limits. A paused read-only review does not start or promote a watch. Opting out releases the temporary watch even if a newer push is waiting. T3Rabbit can restart a watch it verifies it ended itself. If fixes stay paused, coverage is incomplete or the review is cancelled, it ends only the watch it created for that review. It restores a prior checks watch and leaves a merge watch alone. A clean result follows the usual handoff above. Watching grants no permission to edit. Watches on linked computers are left alone because T3 Code doesn't expose enough information to verify a renewal there.
- **Several threads:** The thread that opened the PR gets the review, even if another thread watched it more recently. If no eligible creator is linked, the most recently active thread with a direct link takes its place.
- **No thread.** A new thread can receive an ordinary automatic review. T3Rabbit never opens a writable thread just to send held or untrusted findings.
- **Other people's PRs:** They get reviews too if you [say whose](#other-peoples-prs).
- **Any other PR:** It gets one review each time you [ask for it](#asking-for-a-review).
- **Other people's repos:** It doesn't comment there by default. The findings go to your thread instead.
- **Security:** A PR gets a security review too if a reviewer says it needs one, or [always](#security-reviews) if you want. On a public repo, security problems only go to your thread, and neither the check nor any comment counts them. So there it says "no open comments" instead of "nothing left to fix". Word of a security review that failed only goes to your thread too.
- **What others write:** Only comments by you and whoever opened the PR count, without what they quote from others. The messages to your agent have all it needs, and tell it not to go by the comments on the PR. A thread gets each finding in full once. While it stays open, later messages there only have its place, title and link, and what was said to it since.
- **Paths:** No path of anyone's computer goes on GitHub or to your threads. A file in the PR has its path in the repo, and of any other file only the name stays. What the PR's own code has can stay, if it isn't in someone's home folder.

### Bugs that were already there

If a reviewer spots an actionable bug while reviewing a change or a reply, it can report that the bug already exists on the base and the PR doesn’t make it worse. This includes build failures and incorrect documentation. There’s no extra search for bugs. These reports stay out of PR comments, checks, fix requests and disputes.

The author’s agent can check eligible bugs after review. T3Rabbit checks open and closed issues, skips possible duplicates and requires a trusted automatic review of your own same-repository PR, posting enabled and verified GitHub admin access. It rechecks the account, repository, visibility, head, base and issue list before writing.

- On a **public repository**, T3Rabbit only prepares a private draft. Even a recommendation to file cannot publish it. You can separately instruct your agent to publish a specific draft.
- On a **private repository**, automatic filing of verified, non-sensitive bugs remains enabled by default. Use `fileIssues: []` to disable it or list the repositories you want.
Each PR keeps its own numbers for these bugs across pushes and restarts. A bug keeps its number when its normalized issue title matches. If two reports for the same issue have different evidence, the agent decides on each separately, for example `B4` and `B4_2`.

The closing message shows one linked receipt per filed or already tracked issue. Unfiled reports keep their evidence, suggested fix and reason. Private risks are flagged and public drafts wait for your explicit request. T3Rabbit keeps the full private record, including the evidence for filed issues. Read-only reports stay local. No issue decision holds up the PR.

## What it needs

- T3 Code, running on a Mac or Linux computer that stays on. So far it has only been tried on a Mac.
- T3 Code's `t3` command. The desktop app has it under **Settings → About**.
- The [GitHub CLI](https://cli.github.com), signed in. `gh auth login` in the browser is the easy way, but then `gh`, and every agent that uses it, can read and change all your private repos. To allow less, make a [fine-grained token](https://github.com/settings/personal-access-tokens) for only the repos you want reviewed, with Contents (read), Pull requests (read and write) and Commit statuses (read and write). To file existing bugs, add Issues (read and write). Give it to `gh auth login --with-token`. If your agents push with `gh` too, they need more than that.
- At least one AI model set up in T3 Code. T3Rabbit looks for Astra, Opus and Neon, which come with Codex, Claude and Antigravity. Without any of them it uses your default model. With two or more, the model that wrote the code isn't the one that reviews it.
- A default model in T3 Code (**Settings → Threads**), to open a thread for a PR that has none

## Install

Copy the `t3rabbit` folder and `t3rabbit.ts` into `~/.t3/workflows/`:

| | What it is | Who changes it |
|---|---|---|
| `t3rabbit.ts` | Your [settings](#settings) | You |
| `t3rabbit/` | All the code | Updates |

To get setup reports in chat, set `inboxThread` in `t3rabbit.ts` to the ID of a private local thread before installing. Without it, missing setup is reported only in the `t3rabbit-warning` run and in `~/.t3rabbit/notices/`. Check that folder if reviews don't start.

T3 Code turns it on as soon as both are there. PRs that are already open get no review until their next push.

If you start T3 Code with `T3CODE_HOME` or `--base-dir`, its folder isn't `~/.t3`. Copy both into `workflows` in that folder, and T3Rabbit finds the rest by itself. If you set `T3CODE_WORKFLOWS` to a folder, copy them into that one instead. If you set it to a file, T3 Code only loads that file, so set it to a folder that has your file and T3Rabbit in it.

Within two minutes T3Rabbit reports missing setup and how to fix it. When the required tools are available it reports how many open PRs it leaves alone until the next push. Optional warnings require no acknowledgment.

### Private notices

T3Rabbit saves private reports in `~/.t3rabbit/notices/` before sending them to the verified PR author or requester. If it can't verify a recipient, it keeps the report there. Read-only findings stay on disk. The notice identifies the PR and gives a report code. Match that code to the T3 run title to find the local file. The optional `inboxThread` is for setup and service warnings. It never receives PR findings just because a PR lacks an author. Detailed warnings about stuck reviews and overdue security checks stay local.

A busy thread can take more than five minutes to open a report. T3Rabbit lets the message wait and tries to withdraw it if the PR closes, the commit changes or the recipient loses access. Reports about bugs on the base can still reach the same verified author after a push or merge. It retries a confirmed failure to start once after checking the destination again. An uncertain delivery stays private without an automatic resend. The workflow run shows storage failures. Keep those files private and delete them when you no longer need them.

Reviewers run in T3 Code's "No project". If you never used that, T3Rabbit has T3 Code make it. T3 Code can't if its folder is inside a Git repo, and then you are told what to do.

### Update

Replace the `t3rabbit` folder, and leave `t3rabbit.ts` as it is. Your settings stay, and T3 Code loads the new code without a restart. A new setting has its default until you set it.

Before retiring an unanswered question, the watcher saves its contents in the private notices folder. It can return a current held batch to a verified owner. Old disputes, permission requests and issue drafts stay on disk. The upgrade preserves recorded decisions and stays paused on held work. On a regular scan, T3Rabbit also checks earlier handoffs without waiting for another push. It ends an older local watch only when it can verify the delivered notice, original owner, unchanged head and watch, and that no automatic work remains. It grants no permissions and publishes nothing. T3 Code can postpone an update if an older review or message is still running on a workflow version the update does not contain. A busy computer can miss file changes. Saving the settings file again in your editor triggers another reload.

### Remove

Delete `t3rabbit.ts` and the `t3rabbit` folder. The folder `~/.t3rabbit` also holds private notices and GitHub request counts. Keep any reports you need before removing it.

## Usage limits

When a reviewer is out of usage, the next one on the list takes its place, and nobody is told. When all of them are out, the review waits until the first one has usage again, and says so:

> Every reviewer is out of usage. The review runs at 3:00 PM PST, when GPT-6.3 Astra is back.

- The check, the PR's comment and a message in T3 Code all say this. The check stays pending. The PR's thread is told too, and once more when the review goes on, and so is each thread that [asked for the review](#asking-for-a-review). A PR without a thread doesn't get one for this.
- The review runs a minute after that time. If you get usage back sooner, it notices within about 30 minutes.
- If T3 Code doesn't know when a reviewer is back, all of this says that the review is tried again, without a time. That is after 5 minutes, twice, and then every hour, or sooner if it knows that another one is back by then.
- A new push takes the place of the review that waits.
- T3Rabbit gets the times from `t3 usage limits` and from the threads of its reviewers. It uses only those and how much is used, and keeps nothing else of it, such as your email address.

Reviews count toward the usage of your AI subscriptions. So do security reviews, answers to replies, and the fixes your agents make. By default there is no limit on how many reviewers run at once, and all of them run at high effort. On a small plan, a few busy agents that push often could use up your limit, and then your own work stops too.

These [settings](#settings) and habits help:

- **One reviewer:** Two reviewers for each PR use about twice as much as one. So does a security review on every push.
- **Less effort:** `defaultEffort: "medium"` uses less, but may miss more.
- **Fewer at once:** With `reviewsAtOnce: 2`, the others wait their turn. Each reviewer counts, also when several are on the same PR. No PR is skipped. This spreads the usage out, but hardly lowers the total.
- **Fewer repos:** List only some repos in `review`, such as `["owner/repo"]`. The others get no reviews.
- **Fewer pushes:** Have your agents push once they are done, not after each commit. Commits that are pushed together get one review.

## GitHub's limits

GitHub blocks an account that posts or asks too much in a short time. Then you and your agents can't comment or open PRs either. So T3Rabbit counts what it sends, for all repos and PRs together, and aims to stay below half of each limit that [GitHub names](https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api). The rest is for you and your agents.

- **Posts:** At most 20 in a minute and 100 in an hour. A review counts as one, and so does each finding, answer and check. What is over that waits its turn, first come, first served, and nothing is left out. A review with many findings goes up in parts. On a quiet day, a review doesn't wait for this.
- **The check and the one comment on a PR:** They don't wait in that line. Reviews and answers that wait for room go first. So these two can be out of date for a while, and then say how the PR stands by that time. Your agent gets its message all the same.
- **Everything it asks GitHub:** One request at a time. With many repos to ask about, it checks less often than `checkEverySeconds` says. GitHub has two APIs, each with its own limit for the hour. If nothing is left for one, only the posts that need it wait, but T3Rabbit looks for new pushes once both have room. GitHub also limits how long it works for you, and that is only known after each answer. So a slow answer can take T3Rabbit a few seconds over its share of that.
- **After a restart:** The count goes on, as it is kept in `~/.t3rabbit`. All T3 Codes that you run on one computer share it.
- **Several computers:** They don't know of each other, so each only uses its share. That is set up for two. With more, [set `computers`](#more-than-one-computer).
- **If GitHub blocks your account anyway:** T3Rabbit sends nothing for as long as GitHub says, or else for 5 minutes. Then it tries one thing. If GitHub still refuses, it waits twice as long, up to an hour. If not, the rest follows. T3 Code tells you once, and there is nothing to do.

T3Rabbit can't see what you and your agents send. Many agents that post a lot can use up GitHub's limit without it.

## Your own unfinished review

If your account already has an unfinished GitHub review, T3Rabbit leaves it untouched. It reports the conflict privately, ends the blocked review without clearance and reviews the next push. It never waits for you to submit or discard your draft. GitHub gets no explanation about the draft.

## Settings

Edit `t3rabbit.ts` in your editor. Save it to apply the changes without restarting T3 Code.

```ts
export default t3rabbit({
  review: ["*", "!owner/repo"],
  reviewsAtOnce: 2,
});
```

A setting that you leave out uses its default. A review that is going on uses a changed setting from its next step. The file that comes with T3Rabbit has an example of each setting, with `//` before it. Take that away to use it.

If a name is misspelled or a value is wrong, T3 Code says which one it is and what it can be. The last good settings stay in use until you fix it.

| Setting | What it does | Default |
|---|---|---|
| `review` | Repos whose PRs get reviewed | All |
| `inboxThread` | Existing private local thread ID for setup and service warnings | None |
| `alsoReview` | [Whose PRs](#other-peoples-prs) get reviewed besides your own | Nobody |
| `reviewOnComment` | Repos where the comment `t3rabbit review` [asks for a review](#asking-for-a-review) | All |
| `reviewOnRequest` | Repos where a PR gets a review when someone [asks you on GitHub](#asking-for-a-review) to review it | None |
| `watchPublic` | Public repos where T3Rabbit may watch your own PRs. Anyone’s comments can wake the agent even after opting out. Use Unwatch to stop notifications | None |
| `fileIssues` | Repos eligible for private issue filing or public drafts. Requires admin access and posting enabled | All |
| `readOnlyADay` | How many reviews and answers one PR gets in 24 hours from the [`readOnly` reviewer](#the-reviewer-that-can-only-read) | 10 |
| `postOnMyRepos` | Comment on repos you're an admin of | All |
| `postOnTeamRepos` | Comment on repos you can push to | None |
| `postOnOtherRepos` | Comment on any other repo | None |
| `checkEverySeconds` | How often it checks GitHub | 15 |
| `computers` | On how many computers T3Rabbit runs with your GitHub account, up to 5. Each gets its share of [GitHub's limits](#githubs-limits) | 2 |
| `reviewsAtOnce` | How many reviewers run at once | No limit |
| `reviewers` | [The models that review](#reviewers), best first, and how many of them | One of Astra, Opus, Neon, your default model |
| `securityReviewers` | The same for [security reviews](#security-reviews) | One of Neon, Astra, Opus, your default model |
| `defaultEffort` | [How hard](#effort) they think | High |

In a list, `"*"` is all repos, `"owner/*"` is an account, `"owner/repo"` is one repo, and `"!owner/repo"` leaves one out.

If you rename a repo on GitHub, turn comments on or off for it, or make one with comments public or private, each of its open PRs that gets reviews by itself gets a new one of its latest commit. The check and the comment on the PR can be out of date until that is done.

### Asking for a review

You can have any PR on GitHub reviewed that your account can see, whoever opened it and whatever repo it is in. If you gave `gh` a fine-grained token, that has to have access to the repo. There are two ways:

**In a T3 Code thread.** Say "have T3Rabbit review" and the link. The result comes back to that thread, or to the one it works for if it is a subagent, also if someone pushes in the meantime. On your own PR, the thread that has it makes the changes, whoever asked. If none has it, that is the first one that asked. For your agents to know how, add this to your own `AGENTS.md` or `CLAUDE.md`:

```md
If I ask for a review by T3Rabbit, run this for the PR, and then end your turn. The result comes as a message:
`t3 workflow start t3rabbit-review --input "{\"pr\":\"https://github.com/<owner>/<repo>/pull/<number>\",\"thread\":\"$T3CODE_THREAD_ID\"}" --key "$T3CODE_THREAD_ID-$(date +%s)"`
Only fill in the owner, the repo and the number, and never paste the link itself. If one of them has anything but letters, digits, `-`, `_` and `.`, don't run it, and tell me.
```

**On GitHub.** Comment `t3rabbit review` on the PR. The comment has to say just that. It doesn't count if it was edited, or if it is a quote. What was found goes to the thread that has the PR, or to a new one, or is on the PR if someone else opened it. T3Rabbit's one comment on the PR says how it went, also if nothing was found. On someone else's PR that only gets reviews when you ask, it doesn't show that a comment was resolved until the next review.

- **One review:** Someone else's PR gets one for each time you ask, and none for later pushes. Your own PR gets reviews of its later pushes too, also in a repo that `review` leaves out. If that repo gets another name, ask again.
- **Who can ask:** You can on any PR. People in `full` for a repo in [`alsoReview`](#other-peoples-prs) can with a comment, on any PR in that repo, unless `review` leaves the repo out. The same comment from anyone else does nothing.
- **Which reviewer:** That depends on who opened the PR and who pushed to it, not on who asks. Only your own PRs and those of people in `full` get the one that can run commands. All others get the [`readOnly` reviewer](#the-reviewer-that-can-only-read), also if you ask. It starts right away then, whatever `readOnlyADay` says. Read-only findings stay local. Requesting threads receive a generic notice.
- **What goes on GitHub:** The `postOn…` settings decide that, as for any other PR. Where nothing may be posted, what was found goes to each thread that asked and to the thread that has the PR, or to a new one if there is none.
- **Asking twice:** If you ask again while a review of the same commit is going on, there is no second one. Everyone who asked gets the result. If you ask again later, the whole PR is reviewed again.
- **No review:** If the PR is closed, or your account can't see it, the answer says so.

T3Rabbit finds your own comments with one small request, in all repos at once. When this was measured, GitHub had new ones there within a few seconds, so a review starts within about half a minute.

`reviewOnRequest` starts a review when someone picks you as a reviewer on GitHub. It is off, as a busy project can send many. Only requests to you count, not those to a team you are in, and only those from after you changed the setting. As anyone in the repo may have sent it, a stranger's PR waits 5 minutes, and `readOnlyADay` counts. A request doesn't get a commit reviewed again that already has a finished review. A new commit can get one, and so can one whose review failed. Another base branch changes nothing about that. The comment `t3rabbit review` and the command still review the same commit again. If the review is posted on the PR, GitHub takes it as your answer to the request.

### Other people's PRs

`alsoReview` says whose PRs get reviewed besides your own, and by which reviewer, for each repo. It starts empty.

```ts
alsoReview: {
  "my-company/*": { full: ["team"], readOnly: ["dependabot[bot]"] },
  "auth-ts/auth-ts": { full: ["team", "!octocat"], readOnly: ["*", "!renovate[bot]"] },
},
```

| Reviewer | What it can do |
|---|---|
| `full` | Run commands and tests, the same as on your own PRs |
| `readOnly` | Only [read the files](#the-reviewer-that-can-only-read) of the PR |

> [!WARNING]
> `full` lets the reviewer run commands on your computer while it reads what is in the PR. On a public repo, only name people you trust. `readOnly` is meant for `"*"`, and for Dependabot, whose PRs have release notes written by others.

- It goes by who opened the PR, and then by who pushed to it. Once someone who isn't in `full` pushes to a PR, it gets the `readOnly` reviewer, [also if it's your own](#the-reviewer-that-can-only-read).
- `"team"` is everyone who can push to the repo. GitHub only says who can on repos you can push to yourself. If GitHub can't say, they aren't on the team.
- `"octocat"` is the person with that GitHub username. A bot needs `[bot]` after its name, such as `"dependabot[bot]"`, as somebody else could take the name without it.
- `"!name"` leaves someone out, and the last one that matches counts. The same goes for the repos. Who is in both lists gets `full`.
- `"*"` is everybody. It does nothing in `full`, as any stranger could then get commands to run on your computer. T3 Code shows a warning if it is there.

**People** get the findings as comments on their PR and fix them there. T3Rabbit answers them and you, and nobody else. Only you can say "remember" and "forget". Your threads hear nothing, except of a security problem on a public repo, or that a security review failed there.

As comments are all that people get, their PRs are only reviewed in repos where T3Rabbit may comment. If you can push to a repo but aren't its admin, add it to `postOnTeamRepos` too. T3 Code shows a warning if one is missing.

**Bots** cannot fix findings. Full reviews of bot PRs can go to an agent. For `readOnly`, only a generic notice goes to the thread.

PRs that were open before you added someone get no review until their next push. New repos are noticed within 10 minutes. With `reviewsAtOnce`, your own PRs go first. Only one person per repo should run T3Rabbit, or each PR gets several reviews.

#### The reviewer that can only read

Anyone can write something in a PR that tells the reviewer to do things. So on these PRs it can't do any:

- It can read and search the files of the PR. It can't run commands that change anything, go online, use your sign-ins, or open any other file on your computer. The tools it runs with don't let it, whatever the PR says.
- It doesn't go by the PR's own `CLAUDE.md`, `AGENTS.md` or `.claude/`, nor by yours.
- Tokens, email addresses, and the names of you and your computer are taken out of what it says before that goes anywhere, unless the PR itself has them. So are orders to bots, such as `@dependabot merge`. This finds the usual kinds of tokens, not every secret there is. What keeps your files safe is that it can't open them.

**When a PR gets it.** When the person who opened it is only in `readOnly`, or when someone who isn't in `full` has pushed to it since the last full review. That goes for your own PRs too. T3Rabbit goes by who GitHub says pushed, not by the names on the commits. If GitHub can't say, the PR gets this reviewer. That is so for some old branches, and for forks that are private or gone. A bot that pushes to your PRs, such as one that formats code, counts too, so put it in `full` if you trust it.

The PR then keeps this reviewer for all later pushes, as what was pushed is still in there. That stays so if you trust the person later, or GitHub can say later who it was.

**Which models.**

| Provider | Used for these PRs |
|---|---|
| Claude | Yes |
| Codex | On a Mac. Before each review, T3Rabbit checks that the sandbox holds, and Codex has to say that it takes these limits. It isn't used if your computer or company has settings of its own for Codex, such as in `/etc/codex`. On Linux it was never tried, so it isn't used there |
| Antigravity and all others | No, as nothing was found that limits them enough |

The order in `reviewers` stays, and those that can't be used are left out. If none is left, there is no review, and T3 Code says so. A provider that has environment variables of its own in T3 Code isn't used either. For Codex, its sign-in has to be in `~/.codex/auth.json`, where it is by default.

**How it differs.**

- It waits until nobody has pushed for 5 minutes. One PR gets at most `readOnlyADay` reviews and answers in 24 hours, and then waits.
- The reviewer runs outside the author thread.
- Nothing is remembered or forgotten from these PRs, as those rules count for all later reviews of the repo.
- No untrusted finding text goes to a writable agent automatically. T3Rabbit sends a generic notice and saves details privately. A clean result contains only T3Rabbit's own words. No button or reply is needed.

> [!IMPORTANT]
> A review is never an approval, and the check only says that a review is done. Don't let anything merge PRs just because the check is green. A PR can talk a reviewer into finding nothing.

### Reviewers

**Sharing pause replies.** This list also selects who can interpret replies during a pause. The first eligible reviewer can receive direct human messages, short assistant excerpts, linked PR names and numbers, and a brief reason for the pause. An operational failure can pass the same exchange to the next eligible provider, including a different account. Name the instance explicitly with `@provider` when multiple accounts match. The security reviewer list and the author’s model do not select the interpreter.

`reviewers` says which models review, best first, and how many of them to `use`, for each repo:

```ts
reviewers: {
  "*": { use: 1, from: ["astra", "opus", "neon", "default"] },
  "my-company/*": { use: 2, from: ["astra", "opus:medium", "neon"] },
},
```

- If several repos match, the last one counts, and only that. A repo that none matches, or that one with a `"!"` leaves out, as in `"!owner/repo": {}`, gets T3 Code's default model.
- T3Rabbit takes the first ones that are set up in T3 Code and didn't write the PR. If there are too few, the one that wrote it helps out. `use` is 1 if you leave it out, and `Infinity` is all of them.
- They all start at the same time, and none sees what the others find. You get one review and one message, with the names of all that took part. If several find the same problem, it is posted once, with all their names and in the words of one that rates it worst. If they rate it the same, the security reviewer's words go first.
- If one fails or is at its usage limit, the next one on the list takes its place right away. If none is left, you get what the others found. Only when none of them works does T3Rabbit wait and try again. See [Usage limits](#usage-limits) for when all are out of usage.
- Models are named without a version: `"opus"` is the newest Opus you have.

`"opus"` only runs on Claude. If you have Opus on Antigravity too, that can be the backup:

```ts
"*": { use: 2, from: ["opus", "opus@antigravity", "neon"] },
```

Here Opus and Neon review. If Claude is off or out of usage, Opus on Antigravity takes its place. The two count as the same model, so they never review the same PR side by side, even if one has an older version. With only `"opus@antigravity"`, Opus never runs on Claude. That is for when you only have it there.

#### Effort

A level can follow a colon: `"neon:xhigh"`, or `"opus@antigravity:high"` with a provider. Without one, `defaultEffort` counts. The levels are `off`, `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max` and `ultra`. If a model doesn't have the one you name, it gets the closest. `"opus:default"` leaves it to the model. Reviews never run in Fast mode.

If you mistype a level after a colon, T3 Code shows a warning, and the model runs at `defaultEffort`, as some models have a colon in their name. T3 Code's default model runs as you set it there.

Duplicate matching asks for `low` if the model offers it. When a security review succeeds, matching uses its eligible list, preferring the successful specialist and then an eligible general reviewer. It skips known quota failures from this review. Only a confirmed usage limit or a settled service failure can trigger a replacement. Refusals, permission denials, stops, timeouts and invalid answers leave the original findings separate. Otherwise it keeps the usual level. Provider discovery, waiting for a reviewer slot and all attempts including replacements share one 30-second budget. This doesn't shorten the reviews themselves. A group can include only one finding per reviewer, with one cause and a fix that covers them all. Uncertain, overlapping or cut-off matches stay separate. If matching fails or times out, you get all the original findings.

#### Security reviews

`securityReviewers` works the same way. They go to other models than the normal review, if there are any. A security review identifies what the PR introduces or materially worsens. Only harm introduced or materially worsened by this PR belongs in its findings. Unchanged risks, including serious ones, go in the private pre-existing report. It says how each could happen, who could be harmed, how badly and the smallest safe fix. A failure or a wrong setting alone doesn't make it a security problem.

Each reviewer is first asked whether the PR needs a security review. If one says yes, it starts right then, while the others go on. A reviewer can also ask for one at the end.

Each security attempt has 20 minutes in total, including any wait for permission. T3Rabbit never answers permission requests. General review timing is unchanged.

If T3 confirms it stopped a timed-out security turn, T3Rabbit checks that the same review still owns the open PR at that commit. It allows one recovery attempt across all security reviewers, using the next different eligible model in the configured security review order. It skips the timed-out model even on another provider and skips models already covering other security slots. The recovery instructions allow only reading existing files and the diff, prohibit commands, tests, probes and permission requests, and require reporting verification gaps. A manual stop, an uncertain stop, a refusal or a permission denial ends the attempt. Read-only reviews stay on their isolated tools and get no recovery turn.

For a failed read-only Codex turn, the CLI gives T3Rabbit only an error message. T3Rabbit can try another reviewer for a recognizable service failure, such as overload or a usage limit. An unrecognized message leaves the review incomplete because it could be a refusal.

If no replacement is eligible, recovery fails or only some security reviewers finish, T3Rabbit saves completed findings and check notes in a private report. It gives no clearance or fix request from the incomplete batch. The next push still needs security review from the last successful coverage point.

With `always: true`, every push gets one, and nobody is asked:

```ts
securityReviewers: {
  "*": { use: 1, from: ["neon", "astra", "opus", "default"] },
  "auth-ts/*": { use: 1, from: ["neon", "opus"], always: true },
},
```

If no security reviewer is available, you get the rest of the review. The check stays pending until the security review is done, and the PR's comment says that it is still to come. T3Rabbit tries it until it works. If all its reviewers are out of usage, the check, the comment and the message to the thread say when it runs. On a public repo, only the thread hears which model that waits for. If you stop it, both say that the commit got none, until the next push gets one. Replies alone don't get one.

#### Who sees your code

These lists also decide who gets to see your code:

- A plain name only runs on the provider that makes the model: Codex, Claude, or Antigravity for Gemini. So Opus runs on Claude, on any account you have there. For one account, or for any other provider, add its id in T3 Code: `"opus@claude-work"`, `"omlx/qwen4@opencode"`.
- `"default"` is T3 Code's default model. It reviews when none of the others is set up, or all of them are turned off for the project. It also does when T3 Code can't check their provider for 10 minutes, even if one of them is set up. If it fails, T3 Code's fallback model takes over, if you chose one. Take it out, and nothing that isn't on the list ever reviews. That only goes for repos that have a list, so keep `"*"`: a repo without one gets the default model.
- With just one model on the list, no other takes over.
- A provider that is turned off for a project (**Settings → Providers** in T3 Code, with the project selected) never reviews PRs of that project's repo, whoever opened them. If several projects have the repo, one that turns it off is enough. The next model on the list takes over. If none is left, there is no review, and T3 Code says so. A provider that is only on for some of the projects with the repo counts as turned off.
- T3Rabbit goes by the projects on its own computer, and finds a project's repo by its git remotes. If you rename a repo on GitHub, change the remote too. What is turned off on a linked computer doesn't count.
- This is about who reviews. A thread that has the PR still gets its messages, whichever provider it runs on, as its agent has the code already.

T3Rabbit never approves tool use. T3 Code and providers can still require their own tool permissions. A reviewer should report blocked checks and stay within the access it already has.

## More than one computer

You can run T3Rabbit on several computers, as long as each repo is reviewed by only one of them. Otherwise every push gets a review from each. Split the repos with `review`:

```ts
// One computer: everything except auth-ts
review: ["*", "!auth-ts/*"],

// The other: only auth-ts
review: ["auth-ts/*"],
```

- Split `reviewOnComment` and `reviewOnRequest` the same way, or both computers review a PR that you ask for.
- If T3Rabbit runs on more than two computers with the same GitHub account, set `computers` to how many, on each of them. They share [GitHub's limits](#githubs-limits), and can't know of each other. With only one, `computers: 1` lets it ask GitHub more often.
- If a computer is off, its repos wait until it is back.
- Threads on another computer only get messages if it is linked, in most cases [with full access](#threads-on-another-computer).
- If T3Rabbit sees that another computer reviews the same repo, it says so in T3 Code, once per repo. Both go on reviewing until you leave the repo out on one of them.
- It can only see that from what the other one posts on GitHub. Where nothing goes on GitHub, you get no warning.

### Threads on another computer

If the thread that has a PR is on another computer, T3 Code has to be linked to that one. On the computer that runs T3Rabbit, link it under **Settings → Environments → Linked environments**, and choose **Full access**. Or run this there, with a code from `t3 pair` on the other one:

```sh
t3 environment link <address> --pairing-code <code> --access full-access
```

- Without `--access`, the link only has "approval required" access. With that, or anything else below full access, T3 Code lets no messages through to the threads you started there, whatever mode they run in. Only threads that the link itself started can get them, if they don't run in a mode above its access.
- If T3 Code doesn't let a message through, it tells you, once for each computer. Link that one again with full access, and what still waits is sent within a few minutes, without a new push. It waits for the thread it was for, for up to 7 days after the review, also if you remove the link meanwhile.
- With "read only" access, T3Rabbit leaves the computer out and doesn't tell you. It doesn't know of the threads there then, so a PR of theirs gets a new thread here.

> [!WARNING]
> Full access isn't only for T3Rabbit. All other agents, workflows and MCP clients on this computer can then start threads on the other one too, and send messages to all that are there, also to your own and to those with full access. An agent can do so up to the access of its own thread. If you don't want that, leave the link as it is, and read what is posted on GitHub there. Or run T3Rabbit on the other computer, for the repos you work on there.

## Tests

They run against T3 Code's real workflow engine, with GitHub and the agents faked. You need a T3 Code checkout beside this repo with its packages installed, or its path in `T3CODE`. Those for the `readOnly` reviewer need a Mac, as Codex only does these reviews there.

```sh
tests/run.sh              # everything
tests/run.sh "a new PR"   # tests with this in their name
```

No test can get to the real GitHub: they have no sign-in and no way to go online. The ones named "limits" count all that the fake GitHub gets, and check it against half of each real limit.

Run the full suite locally before opening a PR. On PRs, GitHub checks syntax and whitespace without downloading T3 Code. The Tests workflow runs the full suite daily and on request against both T3 Code's latest release and its `main` branch.

T3 Code has no way yet for a workflow to delete the threads it made, or to take back a message that still waits. For those two, T3Rabbit [uses parts of T3 Code](https://github.com/daveycodez/t3rabbit/issues/12) that can change with any update. If they aren't as it knows them, it leaves old threads and messages where they are, and that stops no review.

When a new commit supersedes a queued review result, reminder or start notice, T3Rabbit checks the exact turn and asks T3 Code to remove it only if it is still queued. It leaves a started turn alone. If the device is offline or the queue can’t be checked, a later look tries again. Explicit reports stay available.

To change a PR watch, T3Rabbit uses the app's connection. It reads the thread and the receipt of its own request to check that nobody asked for the watch again. If it can't tell, it leaves the watch alone and reviews go on.

Reviews themselves use one such part: T3Rabbit reads T3 Code's settings the way its app does, to see which models are off and which is the default. If an update changes that, reviews wait until it works again, and T3 Code shows a warning. T3Rabbit has "No project" made in the same way. If that no longer works, T3 Code asks you to pick "No project" for a new thread, which makes it too.

## License

[MIT](LICENSE). Some review instructions are adapted from [tstack](https://github.com/t3dotgg/tstack) (Copyright (c) 2026 Theo Browne), under the same [MIT license](LICENSE). `tests/grade.ts` is adapted from T3 Code, and [`tests/grade.LICENSE`](tests/grade.LICENSE) is T3 Code's license for it.
