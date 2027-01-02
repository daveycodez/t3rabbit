// The settings of T3Rabbit. An update only replaces the folder next to this file, so what you set here stays.
//
// To set something, take away the "//" before it, change what it says, and save. What is after each "//" is an example. A
// setting that isn't set uses its default. What each one does, and its default: https://github.com/daveycodez/t3rabbit#settings
import { t3rabbit } from "./t3rabbit/main.ts";

export default t3rabbit({
  // Which PRs get reviewed. "!" leaves a repo out.
  // review: ["*", "!owner/repo"],
  // Optional private local thread for setup and service warnings.
  // inboxThread: "your-private-thread-id",
  // alsoReview: { "my-company/*": { full: ["team"], readOnly: ["dependabot[bot]"] } },
  // reviewOnComment: ["owner/*"],
  // reviewOnRequest: ["owner/repo"],
  // Public comments can wake the agent even after switching back to checks. Use Unwatch to stop them.
  // watchPublic: ["owner/repo"],
  // fileIssues: ["owner/repo"],

  // Where reviews are posted on GitHub: on repos you're an admin of, on those you can push to, and on all others.
  // postOnMyRepos: ["*", "!owner/repo"],
  // postOnTeamRepos: ["my-company/*"],
  // postOnOtherRepos: ["owner/repo"],

  // Which models review, best first, how many of them, and how hard they think.
  // Pause replies and brief context can go to these providers in order, even on another account.
  // Only eligible general reviewers with verified tool isolation interpret replies, at low effort.
  // reviewers: { "*": { use: 2, from: ["astra", "opus:medium", "neon"] } },
  // securityReviewers: { "*": { from: ["neon", "opus"], always: true } },
  // defaultEffort: "medium",

  // How many reviewers run at once, how many reviews a PR gets a day from the one that can only read, and how often to
  // check GitHub, in seconds.
  // reviewsAtOnce: 2,
  // readOnlyADay: 5,
  // checkEverySeconds: 30,

  // On how many computers T3Rabbit runs with your GitHub account. Each gets its share of GitHub's limits.
  // computers: 3,
});
