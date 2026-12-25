/** Rules in words, and the form's choices as rules (docs/PROTOCOL.md §3). */
import type { Rule, RuleSpec } from "./types";

export type JoinChoice = "owner" | "only" | "everyone" | "except";
export type SendChoice = "everyone" | "owner" | "only" | "except";

export const JOIN_OPTIONS: { value: JoinChoice; label: string }[] = [
  { value: "owner", label: "Only me" },
  { value: "only", label: "Me and people I name" },
  { value: "everyone", label: "Everyone signed in" },
  { value: "except", label: "Everyone except people I name" },
];

export const SEND_OPTIONS: { value: SendChoice; label: string }[] = [
  { value: "everyone", label: "Everyone who can join" },
  { value: "owner", label: "Only me" },
  { value: "only", label: "Me and people I name" },
  { value: "except", label: "Everyone who can join, except people I name" },
];

export const needsPeople = (choice: JoinChoice | SendChoice) => choice === "only" || choice === "except";

export function toSpec(choice: JoinChoice | SendChoice, people: string[]): RuleSpec {
  if (choice === "everyone") return { mode: "everyone" };
  if (choice === "owner") return { mode: "only", accounts: [] };
  return { mode: choice, accounts: people };
}

/** A rule as the form shows it. */
export function fromRule(rule: Rule): { choice: JoinChoice; people: string[] } {
  if (rule.mode === "everyone") return { choice: "everyone", people: [] };
  const people = (rule.accounts ?? []).map(account => account.uuid);
  if (rule.mode === "only") return { choice: people.length ? "only" : "owner", people };
  return { choice: people.length ? "except" : "everyone", people };
}
