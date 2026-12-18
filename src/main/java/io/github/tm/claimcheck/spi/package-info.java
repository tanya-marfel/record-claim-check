/*
 * Copyright 2026 Tanya Marfel
 *
 * Licensed under the Apache Software License version 2.0, available at
 * http://www.apache.org/licenses/LICENSE-2.0
 */

/**
 * Plugin interfaces for mapping sources and object stores (ADR 0010).
 *
 * <p><strong>Unstable.</strong> These types are a public API in form only. Until an
 * implementation outside this repository uses them, they may change in any release, including in
 * ways an existing implementation will not compile against. ADR 0010 asks for that marking so the
 * interfaces can stay small while the built-in mapping source and object store are still shaping
 * them, and it is the licence for a change such as the {@code maxBytes} parameter on
 * {@link io.github.tm.claimcheck.spi.ObjectStore#get}.
 *
 * <p>Where an implementation that silently kept the old behaviour would be unsafe, a change is
 * made to the signature rather than added as a defaulted method. {@code maxBytes} is such a case:
 * a default that ignored the bound would leave an old implementation buffering an object of
 * whatever size the bucket holds, which is the memory exhaustion the parameter exists to prevent.
 * A compile error is the point, so that enforcement is acknowledged rather than inherited.
 */
package io.github.tm.claimcheck.spi;
