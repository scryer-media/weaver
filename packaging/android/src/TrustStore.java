// SPDX-License-Identifier: GPL-3.0-or-later
package media.scryer.weaver;

import android.util.Base64;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.X509Certificate;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

final class TrustStore {
    static Path snapshot(File directory) throws IOException, GeneralSecurityException {
        TrustManagerFactory factory = TrustManagerFactory.getInstance(
            TrustManagerFactory.getDefaultAlgorithm());
        factory.init((KeyStore) null);
        Path bundle = directory.toPath().resolve("android-roots.pem");
        Path temporary = Files.createTempFile(directory.toPath(), "roots-", ".tmp");
        try {
            int count = 0;
            try (OutputStream out = Files.newOutputStream(temporary)) {
                for (TrustManager manager : factory.getTrustManagers()) {
                    if (!(manager instanceof X509TrustManager)) continue;
                    for (X509Certificate cert : ((X509TrustManager) manager).getAcceptedIssuers()) {
                        out.write("-----BEGIN CERTIFICATE-----\n".getBytes(StandardCharsets.US_ASCII));
                        out.write(Base64.encode(cert.getEncoded(), Base64.DEFAULT));
                        out.write("-----END CERTIFICATE-----\n".getBytes(StandardCharsets.US_ASCII));
                        count++;
                    }
                }
            }
            if (count == 0) throw new GeneralSecurityException("No trusted issuers");
            return Files.move(temporary, bundle, StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }
}
