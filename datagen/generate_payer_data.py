"""Synthetic health-insurance (payer) data for the Contoso Health Plan course project.

Generates one plan year (2025) of eligibility, claims, adjudication, prior authorizations
and premiums, with data as of 2026-01-31, for a fictional health plan with three lines of
business: Commercial (employer groups), Medicare Advantage and Medicaid managed care.

All people, providers and organisations are fictional. Names, SSNs (900-series, never
issued), addresses and phone numbers (555) are synthetic. Output is deterministic for a seed.

Usage:
    python generate_payer_data.py <output_dir> [--seed 2025]

Writes <output_dir>/landing/<source>/... :
    enrollment/        member_demographics.csv, enrollment_834.csv
    claims/            claim_header.csv, claim_line.csv          (837, flattened by clearinghouse)
    claims_x12/        837P_20250315_batch001.txt                 (raw X12 837P sample)
    remittance/        remittance_835.csv                         (adjudication results)
    utilization_mgmt/  prior_auth_278.csv
    finance/           premium_billing.csv
    reference/         plans, employer_groups, providers and code sets
"""
import csv
import math
import random
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

YEAR = 2025
YEAR_START, YEAR_END = date(YEAR, 1, 1), date(YEAR, 12, 31)
CUTOFF = date(2026, 1, 31)          # data extract date: claims received/paid after this are not in the data
PAYER_NAME, PAYER_ID = "CONTOSO HEALTH PLAN", "CONTOSOHP"

# ----------------------------------------------------------------------------- reference data
PLANS = [
    # plan_id, name, lob, product, metal, deductible, oop_max, copay_pcp, copay_spec, copay_er, copay_ip, coins, oon_coins
    ("COM-HMO-GOLD",   "Contoso Gold HMO",        "Commercial", "HMO",  "Gold",   250,  3000, 20, 40, 150, 0,    0.10, None),
    ("COM-PPO-SILVER", "Contoso Silver PPO",      "Commercial", "PPO",  "Silver", 750,  4500, 25, 50, 200, 0,    0.20, 0.40),
    ("COM-HDHP-BRONZE","Contoso Bronze HDHP",     "Commercial", "HDHP", "Bronze", 1650, 4500, 0,  0,  0,   0,    0.10, 0.30),
    ("MA-HMO",         "Contoso Medicare Advantage HMO", "Medicare Advantage", "HMO", "", 0,   5000, 0,  40, 100, 1500, 0.20, None),
    ("MA-PPO",         "Contoso Medicare Advantage PPO", "Medicare Advantage", "PPO", "", 250, 6500, 10, 45, 120, 1800, 0.20, 0.40),
    ("MCD-HMO",        "Contoso Medicaid Managed Care",  "Medicaid", "HMO", "", 0, 0, 0, 0, 0, 0, 0.0, None),
]
PLAN = {p[0]: dict(zip(["plan_id", "plan_name", "lob", "product_type", "metal_level", "deductible", "oop_max",
                        "copay_pcp", "copay_specialist", "copay_er", "copay_ip_admit", "coinsurance",
                        "oon_coinsurance"], p)) for p in PLANS}
TARGET_MLR = {"COM-HMO-GOLD": 0.82, "COM-PPO-SILVER": 0.84, "COM-HDHP-BRONZE": 0.78,
              "MA-HMO": 0.86, "MA-PPO": 0.93, "MCD-HMO": 0.89}
LOB_FACTOR = {"Commercial": 1.70, "Medicare Advantage": 1.0, "Medicaid": 0.75}   # professional allowed vs Medicare rates
FACILITY_FACTOR = {"Commercial": 2.60, "Medicare Advantage": 1.0, "Medicaid": 0.85}  # hospital allowed vs Medicare rates
IP_BASE = {"Commercial": 19800, "Medicare Advantage": 9000, "Medicaid": 7650}   # DRG base rate

# code, type, description, category, medicare rate, auth required, preventive, E/M
PROCEDURES = [
    ("99212", "CPT", "Office visit, established patient, straightforward", "Office Visit", 57, "N", "N", "Y"),
    ("99213", "CPT", "Office visit, established patient, low complexity", "Office Visit", 92, "N", "N", "Y"),
    ("99214", "CPT", "Office visit, established patient, moderate complexity", "Office Visit", 131, "N", "N", "Y"),
    ("99215", "CPT", "Office visit, established patient, high complexity", "Office Visit", 185, "N", "N", "Y"),
    ("99393", "CPT", "Preventive visit, established patient, age 5-11", "Preventive", 112, "N", "Y", "N"),
    ("99395", "CPT", "Preventive visit, established patient, age 18-39", "Preventive", 120, "N", "Y", "N"),
    ("99396", "CPT", "Preventive visit, established patient, age 40-64", "Preventive", 128, "N", "Y", "N"),
    ("G0438", "HCPCS", "Annual wellness visit, initial", "Preventive", 170, "N", "Y", "N"),
    ("G0439", "HCPCS", "Annual wellness visit, subsequent", "Preventive", 130, "N", "Y", "N"),
    ("80053", "CPT", "Comprehensive metabolic panel", "Lab", 11, "N", "N", "N"),
    ("80061", "CPT", "Lipid panel", "Lab", 14, "N", "N", "N"),
    ("85025", "CPT", "Complete blood count with differential", "Lab", 8, "N", "N", "N"),
    ("83036", "CPT", "Hemoglobin A1c", "Lab", 10, "N", "N", "N"),
    ("71046", "CPT", "Chest X-ray, 2 views", "Radiology", 30, "N", "N", "N"),
    ("73721", "CPT", "MRI lower extremity joint without contrast", "Advanced Imaging", 230, "Y", "N", "N"),
    ("70553", "CPT", "MRI brain with and without contrast", "Advanced Imaging", 400, "Y", "N", "N"),
    ("74177", "CPT", "CT abdomen and pelvis with contrast", "Advanced Imaging", 300, "Y", "N", "N"),
    ("99283", "CPT", "Emergency department visit, moderate severity", "Emergency", 70, "N", "N", "N"),
    ("99284", "CPT", "Emergency department visit, high severity", "Emergency", 120, "N", "N", "N"),
    ("99285", "CPT", "Emergency department visit, highest severity", "Emergency", 175, "N", "N", "N"),
    ("90834", "CPT", "Psychotherapy, 45 minutes", "Behavioral Health", 105, "N", "N", "N"),
    ("29881", "CPT", "Knee arthroscopy with meniscectomy", "Outpatient Surgery", 3100, "Y", "N", "N"),
    ("45378", "CPT", "Colonoscopy, diagnostic or screening", "Outpatient Surgery", 950, "N", "Y", "N"),
    ("66984", "CPT", "Cataract removal with intraocular lens", "Outpatient Surgery", 1150, "N", "N", "N"),
    ("97110", "CPT", "Physical therapy, therapeutic exercise, each 15 minutes", "Therapy", 30, "N", "N", "N"),
    ("96413", "CPT", "Chemotherapy/biologic infusion, first hour", "Specialty Drug", 150, "N", "N", "N"),
    ("J1745", "HCPCS", "Injection, infliximab, 10 mg", "Specialty Drug", 55, "Y", "N", "N"),
    ("J9355", "HCPCS", "Injection, trastuzumab, 10 mg", "Specialty Drug", 100, "Y", "N", "N"),
    ("J9035", "HCPCS", "Injection, bevacizumab, 10 mg", "Specialty Drug", 75, "Y", "N", "N"),
    ("99223", "CPT", "Initial hospital inpatient care, high complexity", "Inpatient Professional", 200, "N", "N", "N"),
    ("99232", "CPT", "Subsequent hospital inpatient care, moderate complexity", "Inpatient Professional", 90, "N", "N", "N"),
    ("27447", "CPT", "Total knee arthroplasty", "Inpatient Professional", 1350, "N", "N", "N"),
    ("59400", "CPT", "Routine obstetric care including vaginal delivery", "Inpatient Professional", 2300, "N", "N", "N"),
]
# professional (surgeon/physician) fee when the same CPT is also billed on a facility claim
PROF_RATE = {"29881": 520, "45378": 210, "66984": 560}
# hospital outpatient facility rate for imaging (Medicare-like), billed with a revenue code
FACILITY_IMAGING = {"73721": ("0610", 260), "70553": ("0610", 470), "74177": ("0350", 380), "71046": ("0320", 60)}
PROC = {p[0]: dict(zip(["procedure_code", "code_type", "description", "service_category", "medicare_rate",
                        "auth_required", "is_preventive", "is_em"], p)) for p in PROCEDURES}

ICD10 = [  # code (no dot), description, condition group
    ("E119", "Type 2 diabetes mellitus without complications", "Diabetes"),
    ("I10", "Essential (primary) hypertension", "Hypertension"),
    ("E785", "Hyperlipidemia, unspecified", "Hyperlipidemia"),
    ("J449", "Chronic obstructive pulmonary disease, unspecified", "COPD"),
    ("I509", "Heart failure, unspecified", "Heart Failure"),
    ("N183", "Chronic kidney disease, stage 3", "CKD"),
    ("F329", "Major depressive disorder, single episode, unspecified", "Depression"),
    ("M1711", "Unilateral primary osteoarthritis, right knee", "Osteoarthritis"),
    ("M069", "Rheumatoid arthritis, unspecified", "Rheumatoid Arthritis"),
    ("C50911", "Malignant neoplasm of unspecified site of right female breast", "Cancer"),
    ("C189", "Malignant neoplasm of colon, unspecified", "Cancer"),
    ("H2513", "Age-related nuclear cataract, bilateral", "Cataract"),
    ("J069", "Acute upper respiratory infection, unspecified", "Acute"),
    ("J029", "Acute pharyngitis, unspecified", "Acute"),
    ("R079", "Chest pain, unspecified", "Acute"),
    ("R109", "Unspecified abdominal pain", "Acute"),
    ("M5450", "Low back pain, unspecified", "Acute"),
    ("S93401A", "Sprain of unspecified ligament of right ankle, initial encounter", "Injury"),
    ("J189", "Pneumonia, unspecified organism", "Acute"),
    ("A419", "Sepsis, unspecified organism", "Acute"),
    ("K219", "Gastro-esophageal reflux disease without esophagitis", "Acute"),
    ("O800", "Encounter for full-term uncomplicated delivery", "Maternity"),
    ("Z0000", "Encounter for general adult medical examination without abnormal findings", "Preventive"),
    ("Z00129", "Encounter for routine child health examination without abnormal findings", "Preventive"),
    ("Z1211", "Encounter for screening for malignant neoplasm of colon", "Preventive"),
]
CHRONIC = {"E119": "Diabetes", "I10": "Hypertension", "E785": "Hyperlipidemia", "J449": "COPD",
           "I509": "Heart Failure", "N183": "CKD", "F329": "Depression", "M1711": "Osteoarthritis", "M069": "Rheumatoid Arthritis", "C50911": "Cancer", "C189": "Cancer"}
# prevalence by age band: <18, 18-44, 45-64, 65+
PREVALENCE = {"E119": (.01, .05, .13, .25), "I10": (.03, .12, .35, .60), "E785": (.01, .08, .28, .45),
              "J449": (0, .01, .04, .10), "I509": (0, .003, .015, .08), "N183": (0, .005, .03, .12),
              "F329": (.04, .09, .09, .08), "M1711": (0, .01, .06, .15), "M069": (0, .004, .008, .012), "C50911": (0, .003, .010, .014), "C189": (0, .001, .003, .006)}
ACUTE_DX = ["J069", "J029", "R079", "R109", "M5450"]
ER_DX = ["R079", "R109", "S93401A", "J069", "J189"]

DRGS = [  # drg, description, weight, auth required (elective)
    ("291", "Heart failure and shock with MCC", 1.30, "N"),
    ("190", "Chronic obstructive pulmonary disease with MCC", 1.20, "N"),
    ("193", "Simple pneumonia and pleurisy with MCC", 1.35, "N"),
    ("871", "Septicemia or severe sepsis without MV >96 hours with MCC", 1.90, "N"),
    ("392", "Esophagitis, gastroenteritis and misc digestive disorders without MCC", 0.75, "N"),
    ("470", "Major hip and knee joint replacement without MCC", 1.90, "Y"),
    ("807", "Vaginal delivery without sterilization/D&C without CC/MCC", 0.60, "N"),
]
DRG = {d[0]: d for d in DRGS}
DRG_DX = {"291": "I509", "190": "J449", "193": "J189", "871": "A419", "392": "K219", "470": "M1711", "807": "O800"}
DRG_LOS = {"291": (3, 6), "190": (3, 5), "193": (3, 5), "871": (4, 8), "392": (2, 4), "470": (2, 3), "807": (2, 3)}

CARCS = [  # code, group, description, category
    ("1", "PR", "Deductible amount", "Patient Responsibility"),
    ("2", "PR", "Coinsurance amount", "Patient Responsibility"),
    ("3", "PR", "Co-payment amount", "Patient Responsibility"),
    ("45", "CO", "Charge exceeds fee schedule/maximum allowable", "Contractual"),
    ("16", "CO", "Claim/service lacks information needed for adjudication", "Missing Information"),
    ("18", "CO", "Exact duplicate claim/service", "Duplicate"),
    ("27", "CO", "Expenses incurred after coverage terminated", "Eligibility"),
    ("29", "CO", "The time limit for filing has expired", "Timely Filing"),
    ("50", "CO", "Non-covered: not deemed a medical necessity by the payer", "Medical Necessity"),
    ("197", "CO", "Precertification/authorization/notification absent", "Authorization"),
    ("242", "CO", "Services not provided by network/primary care providers", "Network"),
]
POS = [("10", "Telehealth provided in patient's home"), ("11", "Office"), ("21", "Inpatient hospital"),
       ("22", "On campus-outpatient hospital"), ("23", "Emergency room - hospital"), ("81", "Independent laboratory")]
REVENUE = [("0120", "Room and board - semi-private", "Inpatient"), ("0250", "Pharmacy", "Ancillary"),
           ("0300", "Laboratory", "Ancillary"), ("0320", "Radiology - diagnostic", "Ancillary"),
           ("0360", "Operating room services", "Surgery"), ("0450", "Emergency room", "Emergency"),
           ("0710", "Recovery room", "Surgery"), ("0350", "CT scan", "Ancillary"), ("0610", "MRI - diagnostic", "Ancillary")]
BILL_TYPES = [("0111", "Hospital inpatient, admit through discharge"), ("0131", "Hospital outpatient, admit through discharge")]

STATES = {"CT": ("Hartford", "061"), "NY": ("Albany", "122"), "NJ": ("Trenton", "086"),
          "PA": ("Harrisburg", "171"), "TX": ("Dallas", "752"), "FL": ("Tampa", "336")}
SPECIALTIES = [  # specialty, taxonomy, count, entity type
    ("Family Medicine", "207Q00000X", 110, "1"), ("Internal Medicine", "207R00000X", 90, "1"),
    ("Pediatrics", "208000000X", 45, "1"), ("Cardiology", "207RC0000X", 24, "1"),
    ("Endocrinology", "207RE0101X", 12, "1"), ("Orthopedic Surgery", "207X00000X", 18, "1"),
    ("Pulmonary Disease", "207RP1001X", 12, "1"), ("Psychiatry", "2084P0800X", 18, "1"),
    ("Emergency Medicine", "207P00000X", 30, "1"), ("Diagnostic Radiology", "2085R0202X", 18, "1"),
    ("Gastroenterology", "207RG0100X", 12, "1"), ("Rheumatology", "207RR0500X", 12, "1"), ("Hematology & Oncology", "207RX0202X", 12, "1"),
    ("Physical Therapist", "225100000X", 18, "1"), ("Ophthalmology", "207W00000X", 12, "1"), ("General Acute Care Hospital", "282N00000X", 12, "2"),
    ("Clinical Medical Laboratory", "291U00000X", 6, "2"),
]
CONDITION_SPECIALTY = {"E119": "Endocrinology", "I10": "Cardiology", "I509": "Cardiology", "J449": "Pulmonary Disease",
                       "M1711": "Orthopedic Surgery", "F329": "Psychiatry", "N183": "Internal Medicine", "M069": "Rheumatology", "C50911": "Hematology & Oncology", "C189": "Hematology & Oncology",
                       "E785": "Internal Medicine"}
FIRST = ["James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael", "Linda", "David", "Elizabeth",
         "William", "Barbara", "Richard", "Susan", "Joseph", "Jessica", "Thomas", "Sarah", "Carlos", "Karen",
         "Daniel", "Lisa", "Matthew", "Nancy", "Anthony", "Betty", "Mark", "Sandra", "Priya", "Ashley",
         "Wei", "Emily", "Luis", "Donna", "Andrew", "Michelle", "Omar", "Carol", "Kevin", "Amanda"]
LAST = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Rodriguez", "Martinez",
        "Hernandez", "Lopez", "Gonzalez", "Wilson", "Anderson", "Thomas", "Taylor", "Moore", "Jackson", "Martin",
        "Lee", "Perez", "Thompson", "White", "Harris", "Sanchez", "Clark", "Ramirez", "Lewis", "Robinson",
        "Patel", "Nguyen", "Chen", "Kim", "Singh", "Walker", "Young", "Allen", "King", "Wright"]
INDUSTRIES = ["Manufacturing", "Retail", "Technology", "Education", "Construction", "Hospitality",
              "Financial Services", "Logistics", "Professional Services", "Public Sector"]


def money(x):
    return round(x + 1e-9, 2)


def month_start(d):
    return date(d.year, d.month, 1)


def add_months(d, n):
    y, m = divmod(d.month - 1 + n, 12)
    return date(d.year + y, m + 1, 1)


def month_end(d):
    return add_months(d, 1) - timedelta(days=1)


def age_on(dob, on):
    return on.year - dob.year - ((on.month, on.day) < (dob.month, dob.day))


def age_band_idx(age):
    return 0 if age < 18 else 1 if age < 45 else 2 if age < 65 else 3


def npi_with_check(base9):
    """National Provider Identifier: 9 digits + Luhn check digit computed over '80840' + base."""
    digits = [int(c) for c in "80840" + base9]
    total = 0
    for i, d in enumerate(reversed(digits)):
        if i % 2 == 0:
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return base9 + str((10 - total % 10) % 10)


def poisson(rng, lam):
    if lam <= 0:
        return 0
    l, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= l:
            return k
        k += 1


class Gen:
    def __init__(self, seed):
        self.rng = random.Random(seed)
        self.claim_seq = 4000000000
        self.auth_seq = 700000
        self.members, self.spans, self.providers = [], [], []
        self.groups = []
        self.encounters = []      # one per claim (before versions/duplicates)
        self.auths = []

    # ------------------------------------------------------------------ providers
    def make_providers(self):
        r = self.rng
        used = set()
        for spec, taxonomy, count, etype in SPECIALTIES:
            for state in STATES:
                n = max(1, round(count / len(STATES) * r.uniform(0.8, 1.2)))
                for _ in range(n):
                    while True:
                        base = ("1" if etype == "1" else r.choice("12")) + "".join(r.choice("0123456789") for _ in range(8))
                        npi = npi_with_check(base)
                        if npi not in used:
                            used.add(npi)
                            break
                    if etype == "1":
                        name = f"{r.choice(LAST).upper()}, {r.choice(FIRST).upper()} MD"
                    elif spec.startswith("General"):
                        name = f"{STATES[state][0].upper()} {r.choice(['GENERAL', 'REGIONAL', 'COMMUNITY', 'MEMORIAL'])} HOSPITAL {r.randint(1, 99)}"
                    else:
                        name = f"{r.choice(['QUEST', 'PRECISION', 'ACCU', 'CLEAR'])} DIAGNOSTIC LAB {r.randint(1, 99)}"
                    in_net = r.random() < (0.92 if etype == "2" else 0.88)
                    self.providers.append(dict(npi=npi, provider_name=name, entity_type_code=etype, specialty=spec,
                                               taxonomy_code=taxonomy, network_status="IN" if in_net else "OUT",
                                               state=state, city=STATES[state][0],
                                               tin=f"{r.randint(10, 99)}-{r.randint(1000000, 9999999)}",
                                               effective_date="2018-01-01"))
        self.by_spec_state = defaultdict(list)
        for p in self.providers:
            self.by_spec_state[(p["specialty"], p["state"])].append(p)
        # three primary care physicians who upcode office visits (fraud, waste and abuse pattern)
        pcps = [p for p in self.providers if p["specialty"] in ("Family Medicine", "Internal Medicine") and p["network_status"] == "IN"]
        self.upcoders = {p["npi"] for p in r.sample(pcps, 3)}

    def pick(self, spec, state, in_network_bias=0.9):
        pool = self.by_spec_state[(spec, state)]
        innet = [p for p in pool if p["network_status"] == "IN"]
        if innet and self.rng.random() < in_network_bias:
            return self.rng.choice(innet)
        return self.rng.choice(pool)

    # ------------------------------------------------------------------ members and eligibility
    def make_person(self, dob, gender, state, lob, plan_id, group_id, subscriber_id, rel):
        r = self.rng
        mid = f"M{len(self.members) + 100000001:09d}"
        m = dict(member_id=mid, subscriber_id=subscriber_id or mid, relationship_code=rel,
                 first_name=r.choice(FIRST), last_name=r.choice(LAST), birth_date=dob, gender=gender,
                 ssn=f"9{r.randint(0, 99):02d}-{r.randint(1, 99):02d}-{r.randint(1, 9999):04d}",
                 address_line=f"{r.randint(10, 9999)} {r.choice(['Main', 'Oak', 'Maple', 'Cedar', 'Park', 'Elm'])} St",
                 city=STATES[state][0], state=state, zip=f"{STATES[state][1]}{r.randint(0, 99):02d}",
                 phone=f"555-01{r.randint(0, 99):02d}", lob=lob, plan_id=plan_id, group_id=group_id)
        a = age_on(dob, date(YEAR, 7, 1))
        bi = age_band_idx(a)
        mult = 1.3 if lob == "Medicaid" and a >= 18 else 1.0
        m["chronic"] = [c for c, prev in PREVALENCE.items() if r.random() < prev[bi] * mult and not (c == "C50911" and gender == "M")]
        self.members.append(m)
        return m

    def make_members(self):
        r = self.rng
        # Commercial employer groups
        for g in range(40):
            state = r.choice(list(STATES))
            offered = r.sample(["COM-HMO-GOLD", "COM-PPO-SILVER", "COM-HDHP-BRONZE"], r.choice([1, 2, 2, 3]))
            self.groups.append(dict(group_id=f"G{10001 + g}", group_name=f"{r.choice(LAST)} {r.choice(INDUSTRIES)} {r.choice(['Inc', 'LLC', 'Co', 'Group'])}",
                                    industry=r.choice(INDUSTRIES), state=state,
                                    size_band=r.choice(["51-100", "101-250", "251-500"]), effective_date="2022-01-01",
                                    offered=offered))
        for g in self.groups:
            for _ in range(r.randint(25, 65)):
                plan = r.choice(g["offered"])
                sub_age = r.randint(22, 64)
                dob = date(YEAR - sub_age, r.randint(1, 12), r.randint(1, 28))
                sub = self.make_person(dob, r.choice("MF"), g["state"], "Commercial", plan, g["group_id"], None, "18")
                fam = [sub]
                if r.random() < 0.5:
                    sa = max(22, min(64, sub_age + r.randint(-5, 5)))
                    fam.append(self.make_person(date(YEAR - sa, r.randint(1, 12), r.randint(1, 28)),
                                                "F" if sub["gender"] == "M" else "M", g["state"], "Commercial", plan,
                                                g["group_id"], sub["member_id"], "01"))
                for _ in range(poisson(r, 0.9)):
                    ca = r.randint(0, min(25, sub_age - 18))
                    fam.append(self.make_person(date(YEAR - ca, r.randint(1, 12), r.randint(1, 28)), r.choice("MF"),
                                                g["state"], "Commercial", plan, g["group_id"], sub["member_id"], "19"))
                self.family_spans(fam, "Commercial", g)
        # Medicare Advantage (individual)
        for _ in range(1500):
            a = min(95, 65 + int(r.expovariate(1 / 9)))
            state = r.choice(list(STATES))
            plan = "MA-HMO" if r.random() < 0.6 else "MA-PPO"
            m = self.make_person(date(YEAR - a, r.randint(1, 12), r.randint(1, 28)), r.choice("MFF"), state,
                                 "Medicare Advantage", plan, "", None, "18")
            self.family_spans([m], "Medicare Advantage", None)
        # Medicaid managed care
        for _ in range(1250):
            a = r.randint(0, 18) if r.random() < 0.55 else r.randint(19, 64)
            state = r.choice(list(STATES))
            m = self.make_person(date(YEAR - a, r.randint(1, 12), r.randint(1, 28)), r.choice("MF"), state,
                                 "Medicaid", "MCD-HMO", "", None, "18")
            self.family_spans([m], "Medicaid", None)

    def family_spans(self, fam, lob, group):
        """Coverage spans for a family (834 maintenance). Starts and ends fall on month boundaries."""
        r = self.rng
        p_new, p_term = {"Commercial": (.12, .09), "Medicare Advantage": (.10, .07), "Medicaid": (.20, .18)}[lob]
        start = date(2023, r.randint(1, 12), 1) if r.random() > p_new else date(YEAR, r.randint(2, 11), 1)
        end = None
        if r.random() < p_term:
            end = month_end(date(YEAR, r.randint(max(2, start.month if start.year == YEAR else 2), 12), 1))
            if end < start:
                end = month_end(start)
        change = lob == "Commercial" and group and len(group["offered"]) > 1 and r.random() < 0.06 \
            and start < date(YEAR, 7, 1) and (end is None or end > date(YEAR, 7, 1))
        for m in fam:
            plan = m["plan_id"]
            if change:
                new_plan = r.choice([p for p in group["offered"] if p != plan])
                self.spans.append(dict(member_id=m["member_id"], plan_id=plan, start=start, end=date(YEAR, 6, 30), mtc="021", reason="EC"))
                self.spans.append(dict(member_id=m["member_id"], plan_id=new_plan, start=date(YEAR, 7, 1), end=end,
                                       mtc="001", reason="AI" if end is None else "AI"))
                m["plan_id"] = new_plan
            else:
                self.spans.append(dict(member_id=m["member_id"], plan_id=plan, start=start, end=end,
                                       mtc="021" if end is None else "024", reason="EC" if end is None else "07"))
            m["start"], m["end"] = start, end

    def plan_on(self, member_id, d):
        for s in self.spans_by_member[member_id]:
            if s["start"] <= d and (s["end"] is None or d <= s["end"]):
                return s["plan_id"]
        return None

    def covered_months(self, m):
        out = []
        for s in self.spans_by_member[m["member_id"]]:
            mth = max(month_start(s["start"]), YEAR_START)
            last = min(s["end"] or YEAR_END, YEAR_END)
            while mth <= last:
                out.append((mth, s["plan_id"]))
                mth = add_months(mth, 1)
        return out

    # ------------------------------------------------------------------ encounters (claims before adjudication)
    def new_claim_id(self):
        self.claim_seq += self.rng.randint(1, 9)
        return f"C{self.claim_seq}"

    def day_in(self, mth, last=None):
        end = min(month_end(mth), last or YEAR_END)
        return mth + timedelta(days=self.rng.randint(0, (end - mth).days))

    def prof(self, m, sdate, npi, pos, dx, lines, kind):
        self.encounters.append(dict(claim_type="P", member=m, from_date=sdate, to_date=sdate, billing_npi=npi,
                                    rendering_npi=npi, pos=pos, dx=dx, lines=lines, kind=kind,
                                    bill_type="", drg="", admit_type="", discharge_status=""))

    def inst(self, m, adate, ddate, npi, attending, bill_type, dx, lines, kind, drg="", admit_type=""):
        self.encounters.append(dict(claim_type="I", member=m, from_date=adate, to_date=ddate, billing_npi=npi,
                                    rendering_npi=attending, pos="", dx=dx, lines=lines, kind=kind,
                                    bill_type=bill_type, drg=drg, admit_type=admit_type, discharge_status="01"))

    def em_code(self, npi):
        dist = [.05, .15, .15, .65] if npi in self.upcoders else [.10, .45, .35, .10]
        return self.rng.choices(["99212", "99213", "99214", "99215"], dist)[0]

    def make_encounters(self):
        r = self.rng
        self.spans_by_member = defaultdict(list)
        for s in self.spans:
            self.spans_by_member[s["member_id"]].append(s)
        for m in self.members:
            months = self.covered_months(m)
            if not months:
                continue
            state, lob = m["state"], m["lob"]
            a = age_on(m["birth_date"], date(YEAR, 7, 1))
            pcp_spec = "Pediatrics" if a < 18 else ("Internal Medicine" if a >= 50 else "Family Medicine")
            pcp = self.pick(pcp_spec, state, 0.97)
            chronic = m["chronic"]
            base = (.30 if a < 18 else .28 if a < 45 else .40 if a < 65 else .75) + .10 * len(chronic)
            if lob == "Medicaid":
                base *= 1.1
            er_rate = {"Commercial": .012, "Medicare Advantage": .030, "Medicaid": .048}[lob]
            first_month, last_month = months[0][0], months[-1][0]
            for mth, plan in months:
                last_day = month_end(mth)
                for _ in range(poisson(r, base)):                       # office visits
                    d = self.day_in(mth)
                    if chronic and r.random() < 0.30:
                        cond = r.choice(chronic)
                        prov = self.pick(CONDITION_SPECIALTY[cond], state)
                        dx = [cond] + [c for c in chronic if c != cond][:2]
                    else:
                        prov = pcp
                        dx = ([r.choice(chronic)] if chronic and r.random() < 0.6 else [r.choice(ACUTE_DX)]) + \
                             [c for c in chronic][:2]
                        dx = list(dict.fromkeys(dx))
                    pos = "10" if r.random() < 0.08 else "11"
                    lines = [dict(code=self.em_code(prov["npi"]), mod="95" if pos == "10" else "", units=1)]
                    if pos == "11" and r.random() < 0.45:
                        for lab in r.sample(["80053", "85025", "80061"], r.randint(1, 3)):
                            lines.append(dict(code=lab, mod="", units=1))
                    self.prof(m, d, prov["npi"], pos, dx, lines, "office")
                if "F329" in chronic:                                   # behavioral health
                    for _ in range(poisson(r, 0.35)):
                        prov = self.pick("Psychiatry", state)
                        self.prof(m, self.day_in(mth), prov["npi"], r.choice(["11", "10"]), ["F329"],
                                  [dict(code="90834", mod="", units=1)], "behavioral")
                if r.random() < 0.05 + (0.03 if "M1711" in chronic else 0):   # imaging
                    code = "73721" if "M1711" in chronic and r.random() < 0.6 else r.choice(["71046", "70553", "74177", "71046"])
                    dxi = {"73721": "M1711", "70553": "R079", "74177": "R109", "71046": "R079"}[code]
                    prov = self.pick("Diagnostic Radiology", state)
                    d = self.day_in(mth)
                    self.prof(m, d, prov["npi"], "22", [dxi], [dict(code=code, mod="26", units=1)], "imaging")
                    hosp = self.pick("General Acute Care Hospital", state, 0.95)
                    rev, frate = FACILITY_IMAGING[code]
                    self.inst(m, d, d, hosp["npi"], prov["npi"], "0131", [dxi], [dict(code=code, rev=rev, units=1, rate=frate)], "imaging")
                if r.random() < er_rate * (1.6 if a >= 75 else 1.0):    # emergency visit
                    d = self.day_in(mth)
                    dx = [r.choice(ER_DX)]
                    hosp = self.pick("General Acute Care Hospital", state, 0.95)
                    erdoc = self.pick("Emergency Medicine", state, 0.9)
                    level = r.choices(["99283", "99284", "99285"], [.3, .45, .25])[0]
                    admitted = r.random() < (0.30 if lob == "Medicare Advantage" else 0.13)
                    if admitted:
                        drg = "291" if "I509" in chronic else "190" if "J449" in chronic else r.choice(["193", "871", "392", "193"])
                        self.admission(m, d, hosp, drg, admit_type="1")
                    else:
                        lines = [dict(code=level, rev="0450", units=1)]
                        if r.random() < 0.6:
                            lines.append(dict(code="", rev="0300", units=r.randint(1, 4)))
                        if r.random() < 0.4:
                            lines.append(dict(code="", rev="0320", units=1))
                        self.inst(m, d, d, hosp["npi"], erdoc["npi"], "0131", dx, lines, "er_facility")
                    self.prof(m, d, erdoc["npi"], "23", dx, [dict(code=level, mod="", units=1)], "er_professional")
                if ("I509" in chronic or "J449" in chronic) and r.random() < 0.03:    # direct urgent admission
                    hosp = self.pick("General Acute Care Hospital", state, 0.95)
                    self.admission(m, self.day_in(mth), hosp, "291" if "I509" in chronic else "190", admit_type="2")
                if a >= 18 and r.random() < {"Commercial": .0012, "Medicare Advantage": .006, "Medicaid": .002}[lob]:
                    hosp = self.pick("General Acute Care Hospital", state, 0.95)        # other medical admission
                    self.admission(m, self.day_in(mth), hosp, r.choice(["392", "193", "871", "291"]), admit_type="2")
                if "M1711" in chronic and r.random() < 0.006:                       # elective joint replacement
                    hosp = self.pick("General Acute Care Hospital", state, 0.97)
                    self.admission(m, self.day_in(mth), hosp, "470", admit_type="3")
                if m["gender"] == "F" and 18 <= a <= 40 and lob != "Medicare Advantage" and r.random() < 0.006:
                    hosp = self.pick("General Acute Care Hospital", state, 0.97)
                    self.admission(m, self.day_in(mth), hosp, "807", admit_type="3")
                if "M1711" in chronic and r.random() < 0.005:                       # outpatient knee surgery
                    hosp = self.pick("General Acute Care Hospital", state, 0.95)
                    surgeon = self.pick("Orthopedic Surgery", state)
                    d = self.day_in(mth)
                    self.inst(m, d, d, hosp["npi"], surgeon["npi"], "0131", ["M1711"],
                              [dict(code="29881", rev="0360", units=1), dict(code="", rev="0710", units=1)], "op_surgery")
                    self.prof(m, d, surgeon["npi"], "22", ["M1711"], [dict(code="29881", mod="", units=1, rate=PROF_RATE["29881"])], "op_surgery_prof")
                if a >= 65 and r.random() < 0.004:                                  # cataract surgery
                    hosp = self.pick("General Acute Care Hospital", state, 0.95)
                    eye = self.pick("Ophthalmology", state)
                    d = self.day_in(mth)
                    self.inst(m, d, d, hosp["npi"], eye["npi"], "0131", ["H2513"], [dict(code="66984", rev="0360", units=1)], "op_surgery")
                    self.prof(m, d, eye["npi"], "22", ["H2513"], [dict(code="66984", mod="", units=1, rate=PROF_RATE["66984"])], "op_surgery_prof")
                if a >= 18 and ("M1711" in chronic or r.random() < 0.01) and r.random() < 0.06:   # physical therapy
                    pt = self.pick("Physical Therapist", state)
                    for _ in range(r.randint(2, 6)):
                        self.prof(m, self.day_in(mth), pt["npi"], "11", ["M1711" if "M1711" in chronic else "M5450"],
                                  [dict(code="97110", mod="GP", units=r.randint(2, 4))], "therapy")
                if "M069" in chronic and mth.month % 2 == 1:                       # specialty drug infusion every 8 weeks
                    rheum = self.pick("Rheumatology", state)
                    self.prof(m, self.day_in(mth), rheum["npi"], "11", ["M069"],
                              [dict(code="96413", mod="", units=1), dict(code="J1745", mod="", units=40)], "infusion")
                for cancer, drug, units in (("C50911", "J9355", 45), ("C189", "J9035", 50)):   # oncology infusions
                    if cancer in chronic and r.random() < 0.75:
                        onc = self.pick("Hematology & Oncology", state)
                        self.prof(m, self.day_in(mth), onc["npi"], "11", [cancer],
                                  [dict(code="99215", mod="25", units=1), dict(code="96413", mod="", units=1),
                                   dict(code=drug, mod="", units=units)], "infusion")
                if 45 <= a <= 75 and r.random() < 0.007:                            # screening colonoscopy
                    hosp = self.pick("General Acute Care Hospital", state, 0.95)
                    gi = self.pick("Gastroenterology", state)
                    d = self.day_in(mth)
                    self.inst(m, d, d, hosp["npi"], gi["npi"], "0131", ["Z1211"], [dict(code="45378", rev="0360", units=1)], "op_surgery")
                    self.prof(m, d, gi["npi"], "22", ["Z1211"], [dict(code="45378", mod="", units=1, rate=PROF_RATE["45378"])], "op_surgery_prof")
            # once-a-year services, in a covered month
            mth = r.choice(months)[0]
            prev_p = {"Commercial": .55, "Medicare Advantage": .62, "Medicaid": .48}[lob]
            if r.random() < prev_p:
                if lob == "Medicare Advantage":
                    code, dxp = r.choice(["G0438", "G0439", "G0439"]), "Z0000"
                elif a < 18:
                    code, dxp = "99393", "Z00129"
                else:
                    code, dxp = ("99395" if a < 40 else "99396"), "Z0000"
                lines = [dict(code=code, mod="", units=1)]
                if a >= 18 and r.random() < 0.7:
                    lines.append(dict(code="80061", mod="", units=1))
                self.prof(m, self.day_in(mth), pcp["npi"], "11", [dxp], lines, "preventive")
            if "E119" in chronic and 18 <= a <= 75 and r.random() < 0.76:        # HbA1c test (HEDIS)
                lab = self.pick("Clinical Medical Laboratory", state, 0.95)
                self.prof(m, self.day_in(r.choice(months)[0]), lab["npi"], "81", ["E119"], [dict(code="83036", mod="", units=1)], "lab")
            # services after coverage ended (eligibility denials)
            if m["end"] is not None and m["end"] < YEAR_END and r.random() < 0.10:
                d = m["end"] + timedelta(days=r.randint(1, 45))
                self.prof(m, d, pcp["npi"], "11", [r.choice(ACUTE_DX)], [dict(code=self.em_code(pcp["npi"]), mod="", units=1)], "after_term")

    def admission(self, m, adate, hosp, drg, admit_type):
        r = self.rng
        lo, hi = DRG_LOS[drg]
        los = r.randint(lo, hi)
        ddate = adate + timedelta(days=los)
        attending = self.pick("Internal Medicine" if drg not in ("470", "807") else
                              ("Orthopedic Surgery" if drg == "470" else "Family Medicine"), m["state"])
        dx = [DRG_DX[drg]] + [c for c in m["chronic"] if c != DRG_DX[drg]][:2]
        lines = [dict(code="", rev="0120", units=los), dict(code="", rev="0250", units=r.randint(3, 20)),
                 dict(code="", rev="0300", units=r.randint(2, 12))]
        if drg == "470":
            lines += [dict(code="", rev="0360", units=1), dict(code="", rev="0710", units=1)]
        self.inst(m, adate, ddate, hosp["npi"], attending["npi"], "0111", dx, lines, "inpatient", drg=drg, admit_type=admit_type)
        plines = [dict(code="99223", mod="", units=1, date=adate)] + \
                 [dict(code="99232", mod="", units=1, date=adate + timedelta(days=i)) for i in range(1, los)]
        if drg == "470":
            plines = [dict(code="27447", mod="", units=1, date=adate)] + plines[1:]
        if drg == "807":
            plines = [dict(code="59400", mod="", units=1, date=adate)]
        self.encounters.append(dict(claim_type="P", member=m, from_date=adate, to_date=ddate, billing_npi=attending["npi"],
                                    rendering_npi=attending["npi"], pos="21", dx=dx, lines=plines, kind="inpatient_prof",
                                    bill_type="", drg="", admit_type="", discharge_status=""))

    # ------------------------------------------------------------------ prior authorization (278)
    def auth_for(self, e):
        """Return the auth outcome for a service that needs one: APPROVED, DENIED or NONE."""
        r = self.rng
        roll = r.random()
        outcome = "APPROVED" if roll < 0.88 else "DENIED" if roll < 0.93 else "NONE"
        if outcome == "NONE":
            return outcome
        urgent = r.random() < 0.10
        lead = r.randint(3, 20)
        received = datetime.combine(e["from_date"] - timedelta(days=lead), datetime.min.time()) + timedelta(hours=r.randint(7, 18))
        if urgent:
            hours = r.uniform(4, 60) if r.random() > 0.05 else r.uniform(73, 110)
        else:
            hours = r.uniform(12, 24 * 6) if r.random() > 0.06 else r.uniform(24 * 7 + 2, 24 * 12)
        decided = received + timedelta(hours=hours)
        code = e["lines"][0]["code"] or ("DRG" + e["drg"])
        stype = "INPATIENT_ELECTIVE" if e["claim_type"] == "I" and e["drg"] else \
            "SURGERY_OUTPATIENT" if code == "29881" else "ADVANCED_IMAGING"
        self.auth_seq += 1
        self.auths.append(dict(auth_id=f"PA{self.auth_seq}", member_id=e["member"]["member_id"],
                               requesting_npi=e["rendering_npi"], servicing_npi=e["billing_npi"],
                               service_code=code, service_type=stype, request_type="URGENT" if urgent else "STANDARD",
                               received_ts=received.strftime("%Y-%m-%d %H:%M:%S"),
                               decision_ts=decided.strftime("%Y-%m-%d %H:%M:%S"), decision=outcome,
                               denial_reason="" if outcome == "APPROVED" else r.choice(["NOT_MEDICALLY_NECESSARY", "INSUFFICIENT_INFORMATION"]),
                               valid_from=(e["from_date"] - timedelta(days=lead)).isoformat(),
                               valid_to=(e["from_date"] + timedelta(days=60)).isoformat()))
        return outcome

    def extra_denied_auths(self):
        """Auth requests that were denied and never became claims."""
        r = self.rng
        for _ in range(140):
            m = r.choice(self.members)
            prov = self.pick("Diagnostic Radiology", m["state"])
            d = date(YEAR, r.randint(1, 12), r.randint(1, 28))
            e = dict(member=m, from_date=d, rendering_npi=prov["npi"], billing_npi=prov["npi"], claim_type="P",
                     drg="", lines=[dict(code=r.choice(["73721", "70553", "74177"]))])
            before = len(self.auths)
            while len(self.auths) == before:
                self.auth_for(e)
            self.auths[-1].update(decision="DENIED", denial_reason=r.choice(["NOT_MEDICALLY_NECESSARY", "INSUFFICIENT_INFORMATION"]))

    # ------------------------------------------------------------------ adjudication
    def price(self, e, line, plan, provider):
        lob = plan["lob"]
        if e["claim_type"] == "I" and e["drg"]:
            return None                       # inpatient is priced per DRG at claim level
        code = line.get("code")
        if code:
            rate = line.get("rate", PROC[code]["medicare_rate"]) * line.get("units", 1)
        else:
            rate = {"0300": 25, "0320": 60, "0710": 180, "0250": 40, "0120": 900, "0360": 900}[line["rev"]] * line.get("units", 1)
        if e["claim_type"] == "I" and code in ("99283", "99284", "99285"):
            rate = {"99283": 280, "99284": 450, "99285": 690}[code]       # facility ER rates
        allowed = rate * (FACILITY_FACTOR[lob] if e["claim_type"] == "I" else LOB_FACTOR[lob])
        if provider["network_status"] == "OUT":
            allowed *= 0.9
        return allowed

    def adjudicate_all(self):
        r = self.rng
        prov_by_npi = {p["npi"]: p for p in self.providers}
        acc = defaultdict(lambda: [0.0, 0.0])          # (member, plan) -> [deductible met, oop met]
        claims = []
        for e in self.encounters:
            m = e["member"]
            lag = int(r.gammavariate(2.0, 7.0 if e["claim_type"] == "P" else 12.0))
            e["received_date"] = e["to_date"] + timedelta(days=lag)
            if r.random() < 0.006:
                e["received_date"] = e["to_date"] + timedelta(days=r.randint(200, 260))   # late: timely filing
            e["claim_id"] = self.new_claim_id()
            # billed amounts
            for ln in e["lines"]:
                code = ln.get("code")
                if e["claim_type"] == "I" and e["drg"]:
                    base = {"0120": 2600, "0250": 180, "0300": 95, "0360": 5200, "0710": 950}[ln["rev"]] * ln["units"]
                elif code:
                    base = ln.get("rate", PROC[code]["medicare_rate"]) * ln.get("units", 1) * (3.2 if e["claim_type"] == "I" and "rate" not in ln else 1)
                    if e["claim_type"] == "I" and code in ("99283", "99284", "99285"):
                        base = {"99283": 900, "99284": 1500, "99285": 2400}[code]
                else:
                    base = {"0300": 85, "0320": 210, "0710": 600}[ln["rev"]] * ln["units"]
                ln["billed"] = money(base * r.uniform(2.2, 3.4) if not (e["claim_type"] == "I" and e["drg"]) else base * r.uniform(0.9, 1.2))
            e["total_billed"] = money(sum(ln["billed"] for ln in e["lines"]))
            # data defects found by the platform's data-quality rules
            e["dx_out"] = list(e["dx"])
            if r.random() < 0.003:
                e["dx_out"] = []                                   # missing diagnosis
            e["bad_npi"] = r.random() < 0.002                      # invalid rendering NPI
            claims.append(e)
        # adjudicate in received order (accumulators)
        claims.sort(key=lambda e: (e["received_date"], e["claim_id"]))
        for e in claims:
            m = e["member"]
            plan_id = self.plan_on(m["member_id"], e["from_date"])
            provider = prov_by_npi[e["billing_npi"]]
            e["plan_id"] = plan_id
            denial = None
            if not e["dx_out"]:
                denial = "16"
            elif plan_id is None:
                denial = "27"
            else:
                plan = PLAN[plan_id]
                limit = 365 if plan["lob"] == "Medicaid" else 180
                if (e["received_date"] - e["to_date"]).days > limit:
                    denial = "29"
                elif provider["network_status"] == "OUT" and plan["product_type"] in ("HMO",) \
                        and e["kind"] not in ("er_facility", "er_professional") and not (e["claim_type"] == "I" and e["admit_type"] in ("1", "2")):
                    denial = "242"
                else:
                    needs_auth = (e["claim_type"] == "I" and e["drg"] and DRG[e["drg"]][3] == "Y") or \
                                 any(ln.get("code") and PROC[ln["code"]]["auth_required"] == "Y" for ln in e["lines"])
                    if needs_auth and self.auth_for(e) != "APPROVED":
                        denial = "197"
                    elif (e["kind"] == "imaging" and r.random() < 0.04) or (e["kind"] in ("office", "therapy") and r.random() < 0.01):
                        denial = "50"
                    elif e["claim_type"] == "P" and r.random() < 0.025:
                        denial = "16"                                # incomplete claim, e.g. missing referring provider
            if denial == "27" and e["kind"] == "after_term" and r.random() < 0.06:
                denial = None                                       # paid in error: eligibility not checked
                plan_id = m["plan_id"]
                e["paid_in_error"] = True
            e["denial"] = denial
            plan = PLAN[plan_id] if plan_id else None
            e["lob"] = plan["lob"] if plan else m["lob"]
            for ln in e["lines"]:
                ln.update(allowed=0.0, deductible=0.0, copay=0.0, coinsurance=0.0, paid=0.0)
            if denial:
                continue
            # pricing
            if e["claim_type"] == "I" and e["drg"]:
                total_allowed = IP_BASE[plan["lob"]] * DRG[e["drg"]][2] * (0.9 if provider["network_status"] == "OUT" else 1)
                for ln in e["lines"]:
                    ln["allowed"] = total_allowed * ln["billed"] / e["total_billed"]
            else:
                for ln in e["lines"]:
                    ln["allowed"] = self.price(e, ln, plan, provider)
            for ln in e["lines"]:
                ln["allowed"] = money(min(ln["allowed"], ln["billed"]))
            # member cost share
            key = (m["member_id"], plan_id)
            ded_met, oop_met = acc[key]
            oon = provider["network_status"] == "OUT" and plan["oon_coinsurance"] is not None
            coins_rate = plan["oon_coinsurance"] if oon else plan["coinsurance"]
            preventive = all(ln.get("code") and PROC[ln["code"]]["is_preventive"] == "Y" or ln.get("code") == "80061" and e["kind"] == "preventive"
                             for ln in e["lines"]) or (e["dx_out"][0] == "Z1211")
            copay_done = False
            for ln in e["lines"]:
                allowed = ln["allowed"]
                if plan["lob"] == "Medicaid" or preventive or allowed <= 0:
                    ln["paid"] = allowed
                    continue
                oop_left = max(0.0, plan["oop_max"] - oop_met)
                copay = ded = coins = 0.0
                code = ln.get("code") or ""
                is_em = code and PROC.get(code, {}).get("is_em") == "Y"
                if plan["product_type"] != "HDHP" and not copay_done and not oon:
                    if is_em and e["claim_type"] == "P":
                        spec = prov_by_npi[e["rendering_npi"]]["specialty"]
                        copay = plan["copay_pcp"] if spec in ("Family Medicine", "Internal Medicine", "Pediatrics") else plan["copay_specialist"]
                    elif e["kind"] == "er_facility" and ln.get("rev") == "0450":
                        copay = plan["copay_er"]
                    elif e["kind"] == "inpatient" and plan["copay_ip_admit"]:
                        copay = plan["copay_ip_admit"]
                    if copay:
                        copay = min(copay, allowed, oop_left)
                        copay_done = True
                if not copay:
                    ded = min(max(0.0, plan["deductible"] - ded_met), allowed, oop_left)
                    coins = min((allowed - ded) * coins_rate, max(0.0, oop_left - ded))
                copay, ded, coins = money(copay), money(ded), money(coins)
                ded_met += ded
                oop_met += copay + ded + coins
                ln.update(copay=copay, deductible=ded, coinsurance=coins, paid=money(allowed - copay - ded - coins))
            acc[key] = [ded_met, oop_met]
        self.claims = claims

    # ------------------------------------------------------------------ versions, duplicates, timing, output rows
    def finalize(self):
        r = self.rng
        headers, lines, remits = [], [], []
        true_paid = defaultdict(float)       # (plan_id) -> paid incurred in 2025, before the data cut (for premium calibration)
        extra = []
        for e in self.claims:
            if e["denial"] is None and r.random() < 0.002:
                d = dict(e)
                d["lines"] = [dict(ln) for ln in e["lines"]]
                d["claim_id"] = self.new_claim_id()
                d["received_date"] = e["received_date"] + timedelta(days=r.randint(3, 20))
                d["dup_of"] = e["claim_id"]
                d["paid_duplicate"] = True                       # duplicate that slipped through and was paid
                extra.append(d)
            elif e["denial"] is None and r.random() < 0.015:
                d = dict(e)
                d["lines"] = [dict(ln, allowed=0.0, deductible=0.0, copay=0.0, coinsurance=0.0, paid=0.0) for ln in e["lines"]]
                d["claim_id"] = self.new_claim_id()
                d["received_date"] = e["received_date"] + timedelta(days=r.randint(3, 20))
                d["denial"] = "18"
                d["dup_of"] = e["claim_id"]
                extra.append(d)
        for e in self.claims + extra:
            if e["from_date"] <= YEAR_END and e.get("plan_id") and e["denial"] is None and not e.get("dup_of"):
                true_paid[e["plan_id"]] += sum(ln["paid"] for ln in e["lines"])   # ultimate cost, incl. claims not yet received
            if e["received_date"] > CUTOFF:
                continue
            paid_date = e["received_date"] + timedelta(days=r.randint(5, 30))
            versions = [(1, "1", e["lines"], paid_date)]
            if e["denial"] is None and not e.get("paid_duplicate"):
                roll = r.random()
                if roll < 0.03:     # corrected claim (frequency 7): amounts re-adjudicated
                    f = r.uniform(0.85, 1.12)
                    v2 = []
                    for ln in e["lines"]:
                        al = money(ln["allowed"] * f)
                        ded, cop, coi = money(ln["deductible"] * f), money(ln["copay"] * f), money(ln["coinsurance"] * f)
                        v2.append(dict(ln, billed=money(ln["billed"] * f), allowed=al, deductible=ded, copay=cop,
                                       coinsurance=coi, paid=money(al - ded - cop - coi)))
                    versions.append((2, "7", v2, paid_date + timedelta(days=r.randint(25, 80))))
                elif roll < 0.037:  # voided claim (frequency 8)
                    v2 = [dict(ln, allowed=0.0, deductible=0.0, copay=0.0, coinsurance=0.0, paid=0.0) for ln in e["lines"]]
                    versions.append((2, "8", v2, paid_date + timedelta(days=r.randint(25, 80))))
            m = e["member"]
            for ver, freq, vlines, pdate in versions:
                vrecv = e["received_date"] if ver == 1 else pdate - timedelta(days=r.randint(5, 20))
                if vrecv > CUTOFF:
                    continue
                dx = e["dx_out"] + [""] * 4
                headers.append(dict(claim_id=e["claim_id"], claim_version=ver, frequency_code=freq,
                                    claim_type=e["claim_type"], bill_type=e["bill_type"], member_id=m["member_id"],
                                    subscriber_id=m["subscriber_id"], billing_npi=e["billing_npi"],
                                    rendering_npi=e["rendering_npi"] if not e["bad_npi"] else e["rendering_npi"][:9] + str((int(e["rendering_npi"][9]) + 1) % 10),
                                    place_of_service=e["pos"], admission_type=e["admit_type"],
                                    discharge_status=e["discharge_status"], drg_code=e["drg"],
                                    dx1=dx[0], dx2=dx[1], dx3=dx[2], dx4=dx[3],
                                    statement_from=e["from_date"].isoformat(), statement_to=e["to_date"].isoformat(),
                                    received_date=vrecv.isoformat(), total_billed=money(sum(ln["billed"] for ln in vlines))))
                for i, ln in enumerate(vlines, 1):
                    lines.append(dict(claim_id=e["claim_id"], claim_version=ver, line_number=i,
                                      service_date=(ln.get("date") or e["from_date"]).isoformat(),
                                      procedure_code=ln.get("code") or "", modifier=ln.get("mod", ""),
                                      revenue_code=ln.get("rev", ""), units=ln.get("units", 1), billed_amount=ln["billed"]))
                if pdate > CUTOFF:
                    continue                                       # still pending at the data cut
                denial = e["denial"]
                status = "DENIED" if denial else ("VOID" if freq == "8" else "PAID")
                trace = f"EFT{pdate.strftime('%Y%m%d')}{r.randint(1000, 9999)}"
                for i, ln in enumerate(vlines, 1):
                    remits.append(dict(claim_id=e["claim_id"], claim_version=ver, line_number=i, line_status=status,
                                       billed_amount=ln["billed"], allowed_amount=ln["allowed"],
                                       deductible_amount=ln["deductible"], copay_amount=ln["copay"],
                                       coinsurance_amount=ln["coinsurance"], paid_amount=ln["paid"],
                                       denial_carc=denial or "", adjustment_group="CO" if denial else "",
                                       paid_date=pdate.isoformat(), payment_method="EFT", payment_trace=trace))
        self.headers, self.lines, self.remits, self.true_paid = headers, lines, remits, true_paid

    # ------------------------------------------------------------------ writers
    def write(self, out):
        land = Path(out) / "landing"

        def w(rel, rows, cols):
            p = land / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            with open(p, "w", newline="", encoding="utf-8") as f:
                wr = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
                wr.writeheader()
                for row in rows:
                    wr.writerow({k: (v.isoformat() if isinstance(v, date) else v) for k, v in row.items()})
            return len(rows)

        counts = {}
        counts["members"] = w("enrollment/member_demographics.csv", self.members,
                              ["member_id", "subscriber_id", "relationship_code", "first_name", "last_name", "birth_date",
                               "gender", "ssn", "address_line", "city", "state", "zip", "phone"])
        group_of = {m["member_id"]: m["group_id"] for m in self.members}
        sub_of = {m["member_id"]: m["subscriber_id"] for m in self.members}
        rows = []
        for s in self.spans:
            rows.append(dict(member_id=s["member_id"], subscriber_id=sub_of[s["member_id"]], group_id=group_of[s["member_id"]],
                             plan_id=s["plan_id"], lob=PLAN[s["plan_id"]]["lob"], coverage_start=s["start"],
                             coverage_end=s["end"] or "", maintenance_type_code=s["mtc"],
                             maintenance_reason_code=s["reason"], file_date="2026-01-31"))
        rows += [dict(x) for x in self.rng.sample(rows, 25)]          # resent records (834 full-file overlap)
        counts["enrollment_rows"] = w("enrollment/enrollment_834.csv", rows,
                                      ["member_id", "subscriber_id", "group_id", "plan_id", "lob", "coverage_start", "coverage_end",
                                       "maintenance_type_code", "maintenance_reason_code", "file_date"])
        counts["claim_headers"] = w("claims/claim_header.csv", self.headers, list(self.headers[0]))
        counts["claim_lines"] = w("claims/claim_line.csv", self.lines, list(self.lines[0]))
        counts["remittance_lines"] = w("remittance/remittance_835.csv", self.remits, list(self.remits[0]))
        counts["prior_auths"] = w("utilization_mgmt/prior_auth_278.csv", self.auths, list(self.auths[0]))
        # premiums: calibrated so each plan's true medical loss ratio lands near its target
        mm = defaultdict(int)
        prem_rows = []
        for m in self.members:
            for mth, plan in self.covered_months(m):
                mm[plan] += 1
        pmpm = {p: round(self.true_paid[p] / mm[p] / TARGET_MLR[p], 2) for p in mm}
        for m in self.members:
            for mth, plan in self.covered_months(m):
                prem_rows.append(dict(member_id=m["member_id"], coverage_month=mth, plan_id=plan,
                                      group_id=m["group_id"], premium_amount=pmpm[plan]))
        counts["premium_rows"] = w("finance/premium_billing.csv", prem_rows,
                                   ["member_id", "coverage_month", "plan_id", "group_id", "premium_amount"])
        # reference data
        w("reference/plans.csv", PLAN.values(), list(next(iter(PLAN.values()))))
        w("reference/employer_groups.csv", self.groups, ["group_id", "group_name", "industry", "state", "size_band", "effective_date"])
        counts["providers"] = w("reference/providers.csv", self.providers, list(self.providers[0]))
        w("reference/procedure_codes.csv", PROC.values(), list(next(iter(PROC.values()))))
        w("reference/icd10_codes.csv", [dict(icd10_code=c, icd10_formatted=c[:3] + ("." + c[3:] if len(c) > 3 else ""),
                                             description=d, condition_group=g) for c, d, g in ICD10],
          ["icd10_code", "icd10_formatted", "description", "condition_group"])
        w("reference/drg_codes.csv", [dict(drg_code=d, description=s, relative_weight=wt, auth_required=a) for d, s, wt, a in DRGS],
          ["drg_code", "description", "relative_weight", "auth_required"])
        w("reference/carc_codes.csv", [dict(carc_code=c, adjustment_group=g, description=d, denial_category=k) for c, g, d, k in CARCS],
          ["carc_code", "adjustment_group", "description", "denial_category"])
        w("reference/pos_codes.csv", [dict(pos_code=c, description=d) for c, d in POS], ["pos_code", "description"])
        w("reference/revenue_codes.csv", [dict(revenue_code=c, description=d, category=k) for c, d, k in REVENUE],
          ["revenue_code", "description", "category"])
        w("reference/bill_types.csv", [dict(bill_type=c, description=d) for c, d in BILL_TYPES], ["bill_type", "description"])
        counts["x12_claims"] = self.write_x12(land / "claims_x12" / "837P_20250315_batch001.txt")
        self.pmpm, self.mm = pmpm, mm
        return counts

    def write_x12(self, path):
        """A raw X12 837P (professional) batch for ten claims that also appear in claims/*.csv."""
        prov = {p["npi"]: p for p in self.providers}
        hdr = {(h["claim_id"], h["claim_version"]): h for h in self.headers}
        lns = defaultdict(list)
        for l in self.lines:
            lns[(l["claim_id"], l["claim_version"])].append(l)
        mem = {m["member_id"]: m for m in self.members}
        picks = [h for h in self.headers if h["claim_type"] == "P" and h["claim_version"] == 1 and h["dx1"]
                 and h["received_date"].startswith("2025-03") and (h["claim_id"], 2) not in hdr][:10]
        seg = []
        add = seg.append
        add("ISA*00*          *00*          *ZZ*CLEARHOUSE01   *ZZ*CONTOSOHP      *250315*1200*^*00501*000000101*0*P*:")
        add("GS*HC*CLEARHOUSE01*CONTOSOHP*20250315*1200*101*X*005010X222A1")
        st_start = len(seg)
        add("ST*837*0001*005010X222A1")
        add("BHT*0019*00*BATCH001*20250315*1200*CH")
        add("NM1*41*2*CONTOSO CLEARINGHOUSE*****46*CLEARHOUSE01")
        add("PER*IC*EDI SUPPORT*TE*5550100")
        add(f"NM1*40*2*{PAYER_NAME}*****46*{PAYER_ID}")
        hl = 0
        for h in picks:
            m = mem[h["member_id"]]
            p = prov[h["billing_npi"]]
            hl += 1
            parent = hl
            add(f"HL*{hl}**20*1")
            last, first = (p["provider_name"].split(", ") + [""])[:2]
            add(f"NM1*85*1*{last}*{first.replace(' MD', '')}****XX*{p['npi']}")
            add(f"N3*{100 + hl} HEALTH PLAZA")
            add(f"N4*{p['city'].upper()}*{p['state']}*{STATES[p['state']][1]}01")
            add(f"REF*EI*{p['tin'].replace('-', '')}")
            hl += 1
            add(f"HL*{hl}*{parent}*22*0")
            add(f"SBR*P*18*{m['group_id'] or 'INDIVIDUAL'}******CI")
            add(f"NM1*IL*1*{m['last_name'].upper()}*{m['first_name'].upper()}****MI*{m['member_id']}")
            add(f"DMG*D8*{m['birth_date'].strftime('%Y%m%d')}*{m['gender']}")
            add(f"NM1*PR*2*{PAYER_NAME}*****PI*{PAYER_ID}")
            add(f"CLM*{h['claim_id']}*{h['total_billed']:.2f}***{h['place_of_service']}:B:1*Y*A*Y*Y")
            dxs = [d for d in (h["dx1"], h["dx2"], h["dx3"], h["dx4"]) if d]
            add("HI*" + "*".join(("ABK:" if i == 0 else "ABF:") + d for i, d in enumerate(dxs)))
            for l in lns[(h["claim_id"], 1)]:
                add(f"LX*{l['line_number']}")
                mod = f":{l['modifier']}" if l["modifier"] else ""
                add(f"SV1*HC:{l['procedure_code']}{mod}*{l['billed_amount']:.2f}*UN*{l['units']}***1")
                add(f"DTP*472*D8*{l['service_date'].replace('-', '')}")
        add(f"SE*{len(seg) - st_start + 1}*0001")
        add("GE*1*101")
        add("IEA*1*000000101")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("~\n".join(seg) + "~\n", encoding="utf-8")
        return len(picks)


def main():
    args = sys.argv[1:]
    seed = 2025
    if "--seed" in args:
        k = args.index("--seed")
        seed = int(args[k + 1])
        del args[k:k + 2]
    if len(args) != 1:
        sys.exit(__doc__)
    g = Gen(seed)
    g.make_providers()
    g.make_members()
    g.make_encounters()
    g.adjudicate_all()
    g.extra_denied_auths()
    g.finalize()
    counts = g.write(args[0])
    for k, v in counts.items():
        print(f"{k:18} {v:>9,}")
    print("premium PMPM by plan:", {k: v for k, v in sorted(g.pmpm.items())})


if __name__ == "__main__":
    main()
