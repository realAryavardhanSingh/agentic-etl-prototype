# 7. A static site with recorded answers

Status: accepted

## Context

A live model on a public page needs a key, costs money for each visitor, and gives a different answer every time.

## Decision

The page runs the Python package in the browser. The AI's answers were recorded once and are stored with hashes of the exact questions. A test fails if the pipeline would ask anything else today.

## Consequences

Given up: the visitor can't invent a fault for the AI, and one changed word in a question means that all answers have to be recorded again. In return everything can be repeated, and nothing is sent anywhere.
