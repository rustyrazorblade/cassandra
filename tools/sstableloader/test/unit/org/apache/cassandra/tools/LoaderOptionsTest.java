/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.tools;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Paths;

import com.google.common.net.HostAndPort;
import net.bytebuddy.ByteBuddy;
import net.bytebuddy.agent.ByteBuddyAgent;
import net.bytebuddy.asm.Advice;
import net.bytebuddy.dynamic.loading.ClassReloadingStrategy;

import org.apache.commons.io.FileUtils;
import org.junit.Test;

import org.apache.cassandra.io.util.File;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

// LoaderOptionsTester for custom configuration
public class LoaderOptionsTest
{
    @Test
    public void testNativePort() throws Exception
    {
        //Default Cassandra config
        File config = new File(Paths.get(".", "test", "conf", "cassandra.yaml").normalize());
        String[] args = { "-d", "127.9.9.1", "-f", config.absolutePath(), sstableDirName("legacy_sstables", "legacy_ma_simple") };
        LoaderOptions options = LoaderOptions.builder().parseArgs(args).build();
        assertEquals(9042, options.nativePort);


        // SSL Enabled Cassandra config
        config = new File(Paths.get(".", "test", "conf", "unit-test-conf/test-native-port.yaml").normalize());
        String[] args2 = { "-d", "127.9.9.1", "-f", config.absolutePath(), sstableDirName("legacy_sstables", "legacy_ma_simple") };
        options = LoaderOptions.builder().parseArgs(args2).build();
        assertEquals(9142, options.nativePort);

        HostAndPort hap = HostAndPort.fromString("127.9.9.1");
        InetAddress byName = InetAddress.getByName(hap.getHost());
        assertTrue(options.hosts.contains(new InetSocketAddress(byName, 9142)));

        // test native port set from command line

        config = new File(Paths.get(".", "test", "conf", "unit-test-conf/test-native-port.yaml").normalize().toFile());
        String[] args3 = { "-d", "127.9.9.1", "-p", "9300", "-f", config.absolutePath(), sstableDirName("legacy_sstables", "legacy_ma_simple") };
        options = LoaderOptions.builder().parseArgs(args3).build();
        assertEquals(9300, options.nativePort);

        assertTrue(options.hosts.contains(new InetSocketAddress(byName, 9300)));
    }

    /**
     * Regression testing for CASSANDRA-16280
     *
     * Check that providing encryption parameters to the loader (such as keystore and truststore) won't break loading
     * the options.
     *
     * @throws Exception
     */
    @Test
    public void testEncryptionSettings() throws Exception
    {
        String[] args = { "-d", "127.9.9.1", "-ts", "test.jks", "-tspw", "truststorePass1", "-ks", "test.jks", "-kspw",
                          "testdata1", "--ssl-ciphers", "TLS_RSA_WITH_AES_256_CBC_SHA",
                          "--ssl-alg", "SunX509", "--store-type", "JKS", "--ssl-protocol", "TLS",
                          sstableDirName("legacy_sstables", "legacy_ma_simple") };
        LoaderOptions options = LoaderOptions.builder().parseArgs(args).build();
        assertEquals("test.jks", options.clientEncOptions.keystore);
    }

    /**
     * Tests for client_encryption_options override from the command line.
     */
    @Test
    public void testEncryptionSettingsOverride() throws Exception
    {
        // Default Cassandra config
        File config = new File(Paths.get(".", "test", "conf", "cassandra-mtls.yaml").normalize());
        String[] args = { "-d", "127.9.9.1", "-f", config.absolutePath(),
                          "-ts", "test.jks", "-tspw", "truststorePass1",
                          "-ks", "test.jks", "-kspw", "testdata1",
                          "--ssl-ciphers", "TLS_RSA_WITH_AES_256_CBC_SHA",
                          "--ssl-alg", "SunX509", "--store-type", "JKS", "--ssl-protocol", "TLS",
                          sstableDirName("legacy_sstables", "legacy_ma_simple") };
        LoaderOptions options = LoaderOptions.builder().parseArgs(args).build();
        // Below two lines validating server encryption options is to verify that we are loading config from the yaml
        assertEquals("test/conf/cassandra_ssl_test.keystore", options.serverEncOptions.keystore);
        assertEquals("cassandra", options.serverEncOptions.keystore_password);
        // Below asserts validate the overrides for the client encryption options from the command line
        // Since the values are provided by (and local to) this test, they are hardcoded
        assertEquals("JKS", options.clientEncOptions.store_type);
        assertEquals("test.jks", options.clientEncOptions.truststore);
        assertEquals("truststorePass1", options.clientEncOptions.truststore_password);
        assertEquals("test.jks", options.clientEncOptions.keystore);
        assertEquals("testdata1", options.clientEncOptions.keystore_password);
        assertEquals("TLS_RSA_WITH_AES_256_CBC_SHA", options.clientEncOptions.cipherSuitesArray()[0]);
        assertEquals("SunX509", options.clientEncOptions.algorithm);
    }

    @Test
    public void testThrottleDefaultSettings()
    {
        LoaderOptions options = LoaderOptions.builder().build();
        assertEquals(0, options.throttleBytes, 0);
        assertEquals(0, options.interDcThrottleBytes, 0);
    }

    @Test
    public void testDeprecatedThrottleSettings() throws IOException
    {
        // Default Cassandra config
        File config = new File(Paths.get(".", "test", "conf", "cassandra.yaml").normalize());
        String[] args = { "-t", "200", "-idct", "400", "-d", "127.9.9.1", "-f", config.absolutePath(), sstableDirName("legacy_sstables", "legacy_ma_simple") };
        LoaderOptions options = LoaderOptions.builder().parseArgs(args).build();
        // converts from megabits to bytes
        assertEquals(200 * 125_000, options.throttleBytes, 0);
        assertEquals(400 * 125_000, options.interDcThrottleBytes, 0);
    }

    @Test
    public void testDeprecatedThrottleSettingsWithLongSettingNames() throws IOException
    {
        // Default Cassandra config
        File config = new File(Paths.get(".", "test", "conf", "cassandra.yaml").normalize());
        String[] args = { "--throttle", "200", "--inter-dc-throttle", "400", "-d", "127.9.9.1", "-f", config.absolutePath(), sstableDirName("legacy_sstables", "legacy_ma_simple") };
        LoaderOptions options = LoaderOptions.builder().parseArgs(args).build();
        // converts from megabits to bytes
        assertEquals(200 * 125_000, options.throttleBytes, 0);
        assertEquals(400 * 125_000, options.interDcThrottleBytes, 0);
    }

    @Test
    public void testThrottleSettingsWithLongSettingNames() throws IOException
    {
        // Default Cassandra config
        File config = new File(Paths.get(".", "test", "conf", "cassandra.yaml").normalize());
        String[] args = { "--throttle-mib", "24", "--inter-dc-throttle-mib", "48", "-d", "127.9.9.1", "-f", config.absolutePath(), sstableDirName("legacy_sstables", "legacy_ma_simple") };
        LoaderOptions options = LoaderOptions.builder().parseArgs(args).build();
        // converts from mebibytes to bytes
        assertEquals(24 * 1024 * 1024, options.throttleBytes, 0);
        assertEquals(48 * 1024 * 1024, options.interDcThrottleBytes, 0);
    }

    @Test
    public void failsWhenThrottleSettingAndDeprecatedAreProvided() throws IOException
    {
        File config = new File(Paths.get(".", "test", "conf", "cassandra.yaml").normalize());
        String[] args = { "-t", "200", "-tmib", "200", "-d", "127.9.9.1", "-f", config.absolutePath(), sstableDirName("legacy_sstables", "legacy_ma_simple") };

        failureHelper(args, 1);
    }

    @Test
    public void failsWhenThrottleSettingAndDeprecatedAreProvidedWithLongSettingNames() throws IOException
    {
        File config = new File(Paths.get(".", "test", "conf", "cassandra.yaml").normalize());
        String[] args = { "--throttle", "200", "--throttle-mib", "200", "-d", "127.9.9.1", "-f", config.absolutePath(), sstableDirName("legacy_sstables", "legacy_ma_simple") };

        failureHelper(args, 1);
    }

    @Test
    public void failsWhenInterDCThrottleSettingAndDeprecatedAreProvided() throws IOException
    {
        File config = new File(Paths.get(".", "test", "conf", "cassandra.yaml").normalize());
        String[] args = { "-idct", "200", "-idctmib", "200", "-d", "127.9.9.1", "-f", config.absolutePath(), sstableDirName("legacy_sstables", "legacy_ma_simple") };

        failureHelper(args, 1);
    }

    @Test
    public void failsWhenInterDCThrottleSettingAndDeprecatedAreProvidedWithLongSettingNames() throws IOException
    {
        File config = new File(Paths.get(".", "test", "conf", "cassandra.yaml").normalize());
        String[] args = { "--inter-dc-throttle", "200", "--inter-dc-throttle-mib", "200", "-d", "127.9.9.1", "-f", config.absolutePath(), sstableDirName("legacy_sstables", "legacy_ma_simple") };

        failureHelper(args, 1);
    }

    @Test
    public void testEntireSSTableDefaultSettings()
    {
        LoaderOptions options = LoaderOptions.builder().build();
        assertEquals(0, options.entireSSTableThrottleMebibytes);
        assertEquals(0, options.entireSSTableInterDcThrottleMebibytes);
    }

    @Test
    public void testEntireSSTableSettingsWithLongSettingNames() throws IOException
    {
        // Use long names for the args, i.e. entire-sstable-throttle
        File config = new File(Paths.get(".", "test", "conf", "cassandra.yaml").normalize());
        String[] args = new String[]{ "--entire-sstable-throttle-mib", "350", "--entire-sstable-inter-dc-throttle-mib", "600", "-d", "127.9.9.1", "-f", config.absolutePath(), sstableDirName("legacy_sstables", "legacy_ma_simple") };
        LoaderOptions options = LoaderOptions.builder().parseArgs(args).build();
        assertEquals(350, options.entireSSTableThrottleMebibytes);
        assertEquals(600, options.entireSSTableInterDcThrottleMebibytes);
    }

    private void failureHelper(String[] args, int expectedErrorCode)
    {
        // stop System.exit from ending the test JVM, so we can read the exit code
        installExitTrap();
        System.setProperty(EXIT_TRAP_PROPERTY, "true"); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
        try
        {
            LoaderOptions.builder().parseArgs(args).build();
        }
        catch (Error e)
        {
            String message = e.getMessage();
            if (e.getClass() != Error.class || message == null || !message.startsWith(EXIT_MESSAGE_PREFIX))
                throw e;
            assertEquals(expectedErrorCode, Integer.parseInt(message.substring(EXIT_MESSAGE_PREFIX.length())));
        }
        finally
        {
            System.clearProperty(EXIT_TRAP_PROPERTY); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
        }
    }

    // Copied from SystemExitTrap in unit tests; this module's tests do not compile against the unit tests.
    // JDK 24+ removed the Security Manager (JEP 486), so add a check to Runtime.exit through a Java agent instead.

    private static final String EXIT_TRAP_PROPERTY = "cassandra.test.system_exit_trap";
    private static final String EXIT_MESSAGE_PREFIX = "System.exit blocked by SystemExitTrap, status ";
    private static boolean exitTrapInstalled;

    private static synchronized void installExitTrap()
    {
        if (exitTrapInstalled)
            return;
        ByteBuddyAgent.install();
        new ByteBuddy().redefine(Runtime.class)
                       .visit(Advice.to(ExitAdvice.class).on(named("exit").and(takesArguments(int.class))))
                       .make()
                       .load(null, ClassReloadingStrategy.fromInstalledAgent());
        exitTrapInstalled = true;
    }

    /** Copied into the start of {@link Runtime#exit(int)}.  It may use only JDK classes. */
    static final class ExitAdvice
    {
        @Advice.OnMethodEnter
        static void enter(@Advice.Argument(0) int status)
        {
            if (Boolean.getBoolean(EXIT_TRAP_PROPERTY)) // checkstyle: suppress nearby 'blockSystemPropertyUsage'
                throw new Error(EXIT_MESSAGE_PREFIX + status);
        }
    }

    // Copied from OfflineToolUtils

    public static String sstableDirName(String ks, String cf) throws IOException
    {
        return sstableDir(ks, cf).absolutePath();
    }

    public static File sstableDir(String ks, String cf) throws IOException
    {
        File dataDir = copySSTables();
        File ksDir = new File(dataDir, ks);
        File[] cfDirs = ksDir.tryList((dir, name) -> cf.equals(name) || name.startsWith(cf + '-'));
        return cfDirs[0];
    }

    public static File copySSTables() throws IOException
    {
        File dataDir = new File("build/test/cassandra/data");
        File srcDir = new File("test/data/legacy-sstables/ma");
        FileUtils.copyDirectory(new File(srcDir, "legacy_tables").toJavaIOFile(), new File(dataDir, "legacy_sstables").toJavaIOFile());
        return dataDir;
    }
}
