package com.ledger.balance

import com.lemonappdev.konsist.api.Konsist
import com.lemonappdev.konsist.api.architecture.KoArchitectureCreator.assertArchitecture
import com.lemonappdev.konsist.api.architecture.Layer
import com.lemonappdev.konsist.api.verify.assertFalse
import org.junit.jupiter.api.Test

class HexagonalArchitectureTest {

    private val scope = Konsist.scopeFromPackage("com.ledger.balance..")

    private val domain = Layer("Domain", "..balance.domain..")
    private val port = Layer("Port", "..balance.port..")
    private val application = Layer("Application", "..balance.application..")
    private val adapter = Layer("Adapter", "..balance.adapter..")

    @Test
    fun `hexagonal layers respect dependency direction`() {
        scope.assertArchitecture {
            domain.dependsOnNothing()
            port.doesNotDependOn(application, adapter)
            application.doesNotDependOn(adapter)
        }
    }

    @Test
    fun `domain does not depend on the Spring framework`() {
        Konsist
            .scopeFromPackage("com.ledger.balance.domain..")
            .files
            .assertFalse { it.hasImport { import -> import.name.startsWith("org.springframework") } }
    }
}
