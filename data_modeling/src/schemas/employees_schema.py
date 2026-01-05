from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    ArrayType,
    LongType
)

EMPLOYEE_EVENT_SCHEMA = StructType([
    StructField(
        "employee",
        StructType([
            StructField(
                "department",
                StructType([
                    StructField("id", StringType(), True),
                    StructField(
                        "manager",
                        StructType([
                            StructField(
                                "contact",
                                StructType([
                                    StructField("email", StringType(), True),
                                    StructField("phone", StringType(), True),
                                ]),
                                True
                            ),
                            StructField("id", StringType(), True),
                            StructField("name", StringType(), True),
                        ]),
                        True
                    ),
                    StructField("name", StringType(), True),
                ]),
                True
            ),
            StructField("id", StringType(), True),
            StructField("name", StringType(), True),
            StructField("position", StringType(), True),
            StructField(
                "projects",
                ArrayType(
                    StructType([
                        StructField("projectId", StringType(), True),
                        StructField("projectName", StringType(), True),
                        StructField("startDate", StringType(), True),
                        StructField(
                            "tasks",
                            ArrayType(
                                StructType([
                                    StructField(
                                        "details",
                                        StructType([
                                            StructField("completionDate", StringType(), True),
                                            StructField("expectedCompletion", StringType(), True),
                                            StructField("hoursSpent", LongType(), True),
                                            StructField(
                                                "technologiesUsed",
                                                ArrayType(StringType(), True),
                                                True
                                            ),
                                        ]),
                                        True
                                    ),
                                    StructField("status", StringType(), True),
                                    StructField("taskId", StringType(), True),
                                    StructField("title", StringType(), True),
                                ]),
                                True
                            ),
                            True
                        ),
                    ]),
                    True
                ),
                True
            ),
        ]),
        True
    )
])
