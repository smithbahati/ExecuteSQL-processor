/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.example.nifi.processors;

import org.apache.nifi.annotation.behavior.ReadsAttribute;
import org.apache.nifi.annotation.behavior.ReadsAttributes;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.SeeAlso;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.dbcp.DBCPService;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.*;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.logging.ComponentLog;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.*;
import java.util.regex.Pattern;

@Tags({"sse", "validation", "database", "connection"})
@CapabilityDescription("executesql1 - SSE (Secure SQL Engine) validation processor. Validates database connections against SSE engine configurations without executing SQL queries.")
@SeeAlso({})
@ReadsAttributes({@ReadsAttribute(attribute="", description="")})
@WritesAttributes({
    @WritesAttribute(attribute="sse.validation.result", description="Result of SSE validation (SUCCESS/FAILURE)"),
    @WritesAttribute(attribute="sse.validation.message", description="Detailed message about validation result"),
    @WritesAttribute(attribute="sse.source.connection", description="Source connection string from SSE engine"),
    @WritesAttribute(attribute="sse.target.connection", description="Target connection string from SSE engine")
})
public class ExecuteSQL1 extends AbstractProcessor {

    // Relationships
    public static final Relationship REL_SUCCESS = new Relationship.Builder()
        .name("success")
        .description("SSE validation successful. FlowFile contains validation results.")
        .build();
    public static final Relationship REL_FAILURE = new Relationship.Builder()
        .name("failure")
        .description("SSE validation failed. FlowFile will be penalized and routed to this relationship")
        .build();
    private final Set<Relationship> relationships;

    public static final PropertyDescriptor ENABLE_SSE_VALIDATION = new PropertyDescriptor
            .Builder().name("ENABLE_SSE_VALIDATION")
            .displayName("Enable SSE Validation")
            .description("Enable SSE (Secure SQL Engine) validation to check source and target connections")
            .required(true)
            .allowableValues("true", "false")
            .defaultValue("true")
            .build();

    public static final PropertyDescriptor SSE_ENGINE_CONNECTION_POOL = new PropertyDescriptor
            .Builder().name("SSE_ENGINE_CONNECTION_POOL")
            .displayName("SSE Engine Connection Pool")
            .description("The Controller Service for SSE engine database connection")
            .required(true)
            .identifiesControllerService(DBCPService.class)
            .build();

    public static final PropertyDescriptor SOURCE_CONNECTION_POOL = new PropertyDescriptor
            .Builder().name("SOURCE_CONNECTION_POOL")
            .displayName("Source Connection Pool")
            .description("The Controller Service for source database connection validation")
            .required(true)
            .identifiesControllerService(DBCPService.class)
            .build();

    public static final PropertyDescriptor TARGET_CONNECTION_POOL = new PropertyDescriptor
            .Builder().name("TARGET_CONNECTION_POOL")
            .displayName("Target Connection Pool")
            .description("The Controller Service for target database connection validation")
            .required(true)
            .identifiesControllerService(DBCPService.class)
            .build();

    private final List<PropertyDescriptor> propDescriptors;

    public ExecuteSQL1() {
        final Set<Relationship> r = new HashSet<>();
        r.add(REL_SUCCESS);
        r.add(REL_FAILURE);
        relationships = Collections.unmodifiableSet(r);

        final List<PropertyDescriptor> pds = new ArrayList<>();
        pds.add(ENABLE_SSE_VALIDATION);
        pds.add(SSE_ENGINE_CONNECTION_POOL);
        pds.add(SOURCE_CONNECTION_POOL);
        pds.add(TARGET_CONNECTION_POOL);
        propDescriptors = Collections.unmodifiableList(pds);
    }

    @Override
    public Set<Relationship> getRelationships() {
        return relationships;
    }

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return propDescriptors;
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        FlowFile incoming = null;
        if (context.hasIncomingConnection()) {
            incoming = session.get();
            if (incoming == null) {
                return;
            }
        }

        final ComponentLog logger = getLogger();
        FlowFile outgoing = (incoming == null ? session.create() : incoming);

        try {
            // Perform SSE validation
            final SSEValidationResult validationResult = performSSEValidation(context, outgoing);
            
            // Add validation attributes to FlowFile
            outgoing = session.putAttribute(outgoing, "sse.validation.result", validationResult.getResult());
            outgoing = session.putAttribute(outgoing, "sse.validation.message", validationResult.getMessage());
            
            if (validationResult.getSourceConnection() != null) {
                outgoing = session.putAttribute(outgoing, "sse.source.connection", validationResult.getSourceConnection());
            }
            if (validationResult.getTargetConnection() != null) {
                outgoing = session.putAttribute(outgoing, "sse.target.connection", validationResult.getTargetConnection());
            }
            
            if (!validationResult.isSuccess()) {
                logger.error("SSE validation failed: {}", validationResult.getMessage());
                session.transfer(outgoing, REL_FAILURE);
                return;
            }

            logger.info("SSE validation successful: {}", validationResult.getMessage());
            session.transfer(outgoing, REL_SUCCESS);
            
        } catch (Exception e) {
            logger.error("Unexpected error during SSE validation", e);
            session.transfer(outgoing, REL_FAILURE);
        }
    }

    private SSEValidationResult performSSEValidation(final ProcessContext context, final FlowFile flowFile) {
        final DBCPService sseEngineService = context.getProperty(SSE_ENGINE_CONNECTION_POOL)
                .asControllerService(DBCPService.class);
        final DBCPService sourceService = context.getProperty(SOURCE_CONNECTION_POOL)
                .asControllerService(DBCPService.class);
        final DBCPService targetService = context.getProperty(TARGET_CONNECTION_POOL)
                .asControllerService(DBCPService.class);

        if (sseEngineService == null || sourceService == null || targetService == null) {
            return new SSEValidationResult(false, "SSE validation enabled but required connection pools not configured", null, null);
        }

        try (final Connection sseConnection = sseEngineService.getConnection()) {
            // Query SSE engine for source and target connections
            final String sseQuery = "SELECT " +
                    "o.id AS operation_id, " +
                    "o.start_time, " +
                    "err.environment_id, " +
                    "CONCAT_WS('/', CONCAT_WS(':', src.host, src.port), src.db_name) AS source_connection, " +
                    "CONCAT_WS('/', CONCAT_WS(':', tgt.host, tgt.port), tgt.db_name) AS target_connection " +
                    "FROM sse_engine.operations o " +
                    "INNER JOIN sse_engine.environment_refresh_records err " +
                    "    ON o.id = err.operation_id " +
                    "INNER JOIN sse_engine.environment_configurations ec " +
                    "    ON err.environment_id = ec.id " +
                    "LEFT JOIN sse_engine.database_configurations src " +
                    "    ON ec.source_config_id = src.id " +
                    "LEFT JOIN sse_engine.database_configurations tgt " +
                    "    ON ec.target_config_id = tgt.id " +
                    "WHERE o.type = 'REFRESH_ENVIRONMENT' " +
                    "  AND o.state = 'RUNNING' " +
                    "  AND err.status = 0 " +
                    "ORDER BY o.start_time DESC " +
                    "LIMIT 1";

            try (final PreparedStatement stmt = sseConnection.prepareStatement(sseQuery)) {
                try (final ResultSet rs = stmt.executeQuery()) {
                    if (rs.next()) {
                        final String sseSourceConnection = rs.getString("source_connection");
                        final String sseTargetConnection = rs.getString("target_connection");

                        // Validate source connection
                        final String sourceValidationResult = validateConnection(sourceService, sseSourceConnection, "source");
                        if (!sourceValidationResult.equals("SUCCESS")) {
                            return new SSEValidationResult(false, sourceValidationResult, sseSourceConnection, sseTargetConnection);
                        }

                        // Validate target connection
                        final String targetValidationResult = validateConnection(targetService, sseTargetConnection, "target");
                        if (!targetValidationResult.equals("SUCCESS")) {
                            return new SSEValidationResult(false, targetValidationResult, sseSourceConnection, sseTargetConnection);
                        }

                        return new SSEValidationResult(true, "SSE validation successful", sseSourceConnection, sseTargetConnection);
                    } else {
                        return new SSEValidationResult(false, "No running REFRESH_ENVIRONMENT operation found in SSE engine", null, null);
                    }
                }
            }
        } catch (SQLException e) {
            getLogger().error("Failed to query SSE engine", e);
            return new SSEValidationResult(false, "Failed to query SSE engine: " + e.getMessage(), null, null);
        }
    }

    private String validateConnection(final DBCPService dbcpService, final String expectedConnection, final String connectionType) {
        try (final Connection connection = dbcpService.getConnection()) {
            final String actualConnection = extractConnectionString(connection);
            
            if (isConnectionMatch(actualConnection, expectedConnection)) {
                return "SUCCESS";
            } else {
                return String.format("%s connection validation failed: expected '%s' but got '%s'", 
                    connectionType, expectedConnection, actualConnection);
            }
        } catch (SQLException e) {
            return String.format("Failed to validate %s connection: %s", connectionType, e.getMessage());
        }
    }

    private String extractConnectionString(final Connection connection) throws SQLException {
        final String url = connection.getMetaData().getURL();
        
        if (url.contains("jdbc:oracle:")) {
            // Handle Oracle DESCRIPTION format: jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(HOST=host)(PORT=port))(CONNECT_DATA=(SERVICE_NAME=service)))
            if (url.contains("DESCRIPTION")) {
                String host = null;
                String port = null;
                String serviceName = null;
                String sid = null;
                
                // Extract HOST
                Pattern hostPattern = Pattern.compile("HOST=([^)]+)");
                java.util.regex.Matcher hostMatcher = hostPattern.matcher(url);
                if (hostMatcher.find()) {
                    host = hostMatcher.group(1);
                }
                
                // Extract PORT
                Pattern portPattern = Pattern.compile("PORT=([^)]+)");
                java.util.regex.Matcher portMatcher = portPattern.matcher(url);
                if (portMatcher.find()) {
                    port = portMatcher.group(1);
                }
                
                // Extract SERVICE_NAME (use / separator)
                Pattern servicePattern = Pattern.compile("SERVICE_NAME=([^)]+)");
                java.util.regex.Matcher serviceMatcher = servicePattern.matcher(url);
                if (serviceMatcher.find()) {
                    serviceName = serviceMatcher.group(1);
                }
                
                // Extract SID (use : separator)
                Pattern sidPattern = Pattern.compile("SID=([^)]+)");
                java.util.regex.Matcher sidMatcher = sidPattern.matcher(url);
                if (sidMatcher.find()) {
                    sid = sidMatcher.group(1);
                }
                
                if (host != null && port != null) {
                    if (serviceName != null) {
                        return host + ":" + port + "/" + serviceName;
                    } else if (sid != null) {
                        return host + ":" + port + ":" + sid;
                    }
                }
            } else {
                // Handle simple Oracle format: jdbc:oracle:thin:@host:port:sid or jdbc:oracle:thin:@host:port/service
                Pattern pattern = Pattern.compile("@([^:]+):(\\d+)[:/]([^?]+)");
                java.util.regex.Matcher matcher = pattern.matcher(url);
                if (matcher.find()) {
                    String host = matcher.group(1);
                    String port = matcher.group(2);
                    String database = matcher.group(3);
                    
                    // IMPORTANT: Always normalize to consistent format for comparison
                    // If the original URL used '/', treat as SERVICE_NAME (use /)
                    // If the original URL used ':', treat as SID (use :)
                    String separator = url.contains("/" + database) ? "/" : ":";
                    return host + ":" + port + separator + database;
                }
            }
        }
        
        // Add other database URL patterns as needed
        return url;
    }

    private boolean isConnectionMatch(final String actual, final String expected) {
        if (actual.equals(expected)) {
            return true;
        }
        
        // Handle Oracle SID vs Service Name format - allow both : and / as equivalent
        // Extract host:port part and database part separately
        final String[] actualParts = splitConnectionString(actual);
        final String[] expectedParts = splitConnectionString(expected);
        
        if (actualParts != null && expectedParts != null && actualParts.length == 2 && expectedParts.length == 2) {
            // Compare host:port part (must be exact match)
            if (actualParts[0].equals(expectedParts[0])) {
                // Compare database part (case-sensitive but separator-agnostic)
                // For Oracle, SID and Service Name with same database name should match
                return actualParts[1].equals(expectedParts[1]);
            }
        }
        
        return false;
    }

    private String[] splitConnectionString(final String connection) {
        // For Oracle connections like host:port:SID or host:port/SERVICE_NAME
        // We need to find the port separator first, then the database separator
        
        // Find the first colon (separates host from port)
        int firstColonIndex = connection.indexOf(':');
        if (firstColonIndex == -1) {
            return null; // Invalid format
        }
        
        // Find the second colon or slash (separates port from database)
        int secondColonIndex = connection.indexOf(':', firstColonIndex + 1);
        int slashIndex = connection.indexOf('/', firstColonIndex + 1);
        
        // Use whichever comes first (or exists)
        int dbSeparatorIndex = -1;
        if (secondColonIndex != -1 && slashIndex != -1) {
            dbSeparatorIndex = Math.min(secondColonIndex, slashIndex);
        } else if (secondColonIndex != -1) {
            dbSeparatorIndex = secondColonIndex;
        } else if (slashIndex != -1) {
            dbSeparatorIndex = slashIndex;
        }
        
        if (dbSeparatorIndex > firstColonIndex && dbSeparatorIndex < connection.length() - 1) {
            String hostPort = connection.substring(0, dbSeparatorIndex);
            String database = connection.substring(dbSeparatorIndex + 1);
            return new String[]{hostPort, database};
        }
        
        return null;
    }

    // Inner class to hold SSE validation results
    private static class SSEValidationResult {
        private final boolean success;
        private final String message;
        private final String sourceConnection;
        private final String targetConnection;

        public SSEValidationResult(boolean success, String message, String sourceConnection, String targetConnection) {
            this.success = success;
            this.message = message;
            this.sourceConnection = sourceConnection;
            this.targetConnection = targetConnection;
        }

        public boolean isSuccess() { return success; }
        public String getResult() { return success ? "SUCCESS" : "FAILURE"; }
        public String getMessage() { return message; }
        public String getSourceConnection() { return sourceConnection; }
        public String getTargetConnection() { return targetConnection; }
    }
}