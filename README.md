# NiFi ExecuteSQL Custom Processor

This project contains a custom Apache NiFi processor for executing SQL queries against databases.

## Project Structure

```
executesql/
├── pom.xml                                    # Root Maven POM
├── nifi-executesql-processors/               # Processor implementation module
│   ├── pom.xml                               # Processors module POM
│   └── src/
│       ├── main/
│       │   ├── java/
│       │   │   └── com/example/nifi/processors/
│       │   │       └── ExecuteSQLProcessor.java    # Main processor class
│       │   └── resources/
│       │       └── META-INF/services/
│       │           └── org.apache.nifi.processor.Processor  # Service descriptor
│       └── test/
│           └── java/
│               └── com/example/nifi/processors/
│                   └── ExecuteSQLProcessorTest.java         # Test class
└── nifi-executesql-nar/                     # NAR packaging module
    ├── pom.xml                               # NAR module POM
    └── src/
        └── main/
            └── resources/
                └── META-INF/
                    └── MANIFEST.MF           # NAR manifest
```

## Building the Processor

1. Ensure you have Maven 3.6+ and Java 8+ installed
2. Run the following command from the project root:

```bash
mvn clean package
```

3. The built NAR file will be located at:
   `nifi-executesql-nar/target/nifi-executesql-nar-1.0.0.nar`

## Deployment

1. Copy the NAR file to your NiFi installation's `lib/` directory
2. Restart NiFi
3. The ExecuteSQL processor will be available in the processor palette

## Features

- Executes SQL SELECT queries against configured databases
- Uses NiFi's Database Connection Pooling Service
- Handles query results and creates FlowFiles
- Proper error handling and relationship routing

## Configuration

The processor requires:
- **Database Connection Pooling Service**: A configured DBCP service
- **SQL Select Query**: The SQL query to execute

## Relationships

- **success**: FlowFiles with successful query results
- **failure**: FlowFiles when query execution fails