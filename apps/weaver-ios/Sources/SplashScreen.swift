// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import SwiftUI

/// What `Assets.xcassets` holds. Each has a light and a dark form.
extension Color {
    static let ground = Color("Ground")
    static let ink = Color("Ink")
}

extension Image {
    static let lockup = Image("Lockup")
}

/// The launch screen, drawn again in the same place until the page is there.
struct SplashScreen: View {
    var body: some View {
        Image.lockup
            .accessibilityLabel(Text(verbatim: "Weaver"))
            .frame(maxWidth: .infinity, maxHeight: .infinity)
            .background(Color.ground)
            // The launch screen centres on the whole screen, bars included.
            .ignoresSafeArea()
    }
}
