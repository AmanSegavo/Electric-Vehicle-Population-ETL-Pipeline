-- PostgreSQL schema for the Washington State EV population dataset.
-- Original source columns are retained to preserve the raw import structure.

CREATE TABLE IF NOT EXISTS table_m3 (
    "VIN (1-10)"                                          VARCHAR(10),
    "County"                                              VARCHAR(100),
    "City"                                                VARCHAR(100),
    "State"                                               VARCHAR(2),
    "Postal Code"                                         VARCHAR(10),
    "Model Year"                                          INTEGER,
    "Make"                                                VARCHAR(100),
    "Model"                                               VARCHAR(100),
    "Electric Vehicle Type"                               VARCHAR(100),
    "Clean Alternative Fuel Vehicle (CAFV) Eligibility"   VARCHAR(100),
    "Electric Range"                                      INTEGER,
    "Legislative District"                                INTEGER,
    "DOL Vehicle ID"                                      BIGINT PRIMARY KEY,
    "Vehicle Location"                                    VARCHAR(100),
    "Electric Utility"                                    VARCHAR(300),
    "2020 GEOID"                                          VARCHAR(20)
);
