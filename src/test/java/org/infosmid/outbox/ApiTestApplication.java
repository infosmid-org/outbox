package org.infosmid.outbox;

import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;

/**
 * The application for the API tests. The outbox is a library without an application class; the tests start it
 * through its auto-configuration only, without a component scan.
 */
@SpringBootConfiguration
@EnableAutoConfiguration
class ApiTestApplication {
}
