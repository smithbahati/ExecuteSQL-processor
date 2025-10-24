package com.example.nifi.processors;

import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.Before;
import org.junit.Test;
import org.junit.Assert;

public class ExecuteSQL1Test {

    private TestRunner testRunner;
    private ExecuteSQL1 processor;

    @Before
    public void init() {
        processor = new ExecuteSQL1();
        testRunner = TestRunners.newTestRunner(processor);
    }

    @Test
    public void testProcessor() {
        // Add test implementation here
    }

    @Test
    public void testSSEValidation() {
        // Test SSE validation functionality
        // Note: This processor is now a pure SSE validation processor
        // Add mock connection pools and test logic for SSE validation
    }

    @Test
    public void testOracleConnectionMatching() {
        // Test Oracle SID vs Service Name equivalence
        
        // Test case 1: Exact match
        Assert.assertTrue("Exact match should return true", 
            invokeIsConnectionMatch("192.168.53.176:1521:KET24TST1", "192.168.53.176:1521:KET24TST1"));
        
        // Test case 2: SID vs Service Name equivalence (same database name)
        Assert.assertTrue("SID and Service Name with same database should match", 
            invokeIsConnectionMatch("192.168.53.176:1521:KET24TST1", "192.168.53.176:1521/KET24TST1"));
        
        // Test case 3: Service Name vs SID equivalence (same database name)
        Assert.assertTrue("Service Name and SID with same database should match", 
            invokeIsConnectionMatch("192.168.53.176:1521/KET24TST1", "192.168.53.176:1521:KET24TST1"));
        
        // Test case 4: Different hosts should not match
        Assert.assertFalse("Different hosts should not match", 
            invokeIsConnectionMatch("192.168.53.176:1521:KET24TST1", "192.168.53.177:1521:KET24TST1"));
        
        // Test case 5: Different ports should not match
        Assert.assertFalse("Different ports should not match", 
            invokeIsConnectionMatch("192.168.53.176:1521:KET24TST1", "192.168.53.176:1522:KET24TST1"));
        
        // Test case 6: Different database names should not match
        Assert.assertFalse("Different database names should not match", 
            invokeIsConnectionMatch("192.168.53.176:1521:KET24TST1", "192.168.53.176:1521:DIFFERENT"));
        
        // Test case 7: Case sensitivity test
        Assert.assertFalse("Database names should be case sensitive", 
            invokeIsConnectionMatch("192.168.53.176:1521:KET24TST1", "192.168.53.176:1521:ket24tst1"));
    }

    // Helper method to invoke private isConnectionMatch method via reflection
    private boolean invokeIsConnectionMatch(String actual, String expected) {
        try {
            java.lang.reflect.Method method = ExecuteSQL1.class.getDeclaredMethod("isConnectionMatch", String.class, String.class);
            method.setAccessible(true);
            return (Boolean) method.invoke(processor, actual, expected);
        } catch (Exception e) {
            throw new RuntimeException("Failed to invoke isConnectionMatch method", e);
        }
    }
}