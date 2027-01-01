package dev.miniraft;

/** A command in the log, with the term (election number) of the leader that received it. */
public record Entry(long term, String command) {}
