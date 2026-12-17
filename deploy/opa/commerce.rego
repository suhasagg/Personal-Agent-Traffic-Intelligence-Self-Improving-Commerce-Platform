package ati.commerce
import rego.v1

revision := "commerce-v1"
default allow := false
allow if {
    input.revision == revision
    required := {"fresh_evidence","agent_verified","merchant_verified","customer_consent","exact_quote_approved","intent_matched","content_review_clear","currency_allowed","order_budget","category_allowed","one_time_purchase"}
    every key in required {
        input.checks[key] == true
    }
    every value in input.checks {
        value == true
    }
}
decision := {"allow": allow, "revision": revision}
