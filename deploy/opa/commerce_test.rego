package ati.commerce
import rego.v1
good := {"fresh_evidence":true,"agent_verified":true,"merchant_verified":true,"customer_consent":true,"exact_quote_approved":true,"intent_matched":true,"content_review_clear":true,"currency_allowed":true,"order_budget":true,"category_allowed":true,"one_time_purchase":true}
test_allow if { allow with input as {"checks":good,"revision":"commerce-v1"} }
test_wrong_revision if { not allow with input as {"checks":good,"revision":"wrong"} }
test_failed_check if { not allow with input as {"checks":object.union(good,{"order_budget":false}),"revision":"commerce-v1"} }
test_missing if { not allow with input as {"checks":{},"revision":"commerce-v1"} }
