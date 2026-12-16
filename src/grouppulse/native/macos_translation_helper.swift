import AppKit
import Foundation
import SwiftUI
import Translation

private struct HelperRequest: Decodable {
    let texts: [String]
}

private struct HelperResponse: Encodable {
    let ok: Bool
    let status: String
    let translations: [String]?
    let error: String?
}

@MainActor
private final class HelperModel: ObservableObject {
    @Published var configuration = TranslationSession.Configuration(
        source: Locale.Language(identifier: "en"),
        target: Locale.Language(identifier: "zh-Hans")
    )
    var action: (TranslationSession) async -> Void = { _ in }
}

private struct HelperView: View {
    @ObservedObject var model: HelperModel

    var body: some View {
        Color.clear
            .frame(width: 1, height: 1)
            .translationTask(model.configuration) { session in
                await model.action(session)
            }
    }
}

@MainActor
private final class AppDelegate: NSObject, NSApplicationDelegate {
    private var window: NSWindow?
    private var model: HelperModel?
    private var hasFinished = false

    private let sourceLanguage = Locale.Language(identifier: "en")
    private let targetLanguage = Locale.Language(identifier: "zh-Hans")

    func applicationDidFinishLaunching(_ notification: Notification) {
        let arguments = CommandLine.arguments
        guard arguments.count >= 4 else {
            finish(
                HelperResponse(
                    ok: false,
                    status: "error",
                    translations: nil,
                    error: "usage: mode input.json output.json"
                ),
                outputURL: nil
            )
            return
        }

        let mode = arguments[1]
        let inputURL = URL(fileURLWithPath: arguments[2])
        let outputURL = URL(fileURLWithPath: arguments[3])

        do {
            let input = try Data(contentsOf: inputURL)
            let request = try JSONDecoder().decode(HelperRequest.self, from: input)
            Task { @MainActor in
                switch mode {
                case "status":
                    await writeStatus(outputURL: outputURL)
                case "prepare":
                    await prepareLanguagePack(outputURL: outputURL)
                case "translate":
                    await translate(request.texts, outputURL: outputURL)
                default:
                    finish(
                        HelperResponse(
                            ok: false,
                            status: "error",
                            translations: nil,
                            error: "unknown mode"
                        ),
                        outputURL: outputURL
                    )
                }
            }
        } catch {
            finish(
                HelperResponse(
                    ok: false,
                    status: "error",
                    translations: nil,
                    error: "cannot read helper request"
                ),
                outputURL: outputURL
            )
        }
    }

    private func languageStatus() async -> LanguageAvailability.Status {
        await LanguageAvailability().status(from: sourceLanguage, to: targetLanguage)
    }

    private func writeStatus(outputURL: URL) async {
        let status = await languageStatus()
        finish(
            HelperResponse(
                ok: status == .installed,
                status: statusName(status),
                translations: nil,
                error: status == .installed ? nil : "language pack is not installed"
            ),
            outputURL: outputURL
        )
    }

    private func translate(_ texts: [String], outputURL: URL) async {
        guard texts.count <= 128, texts.allSatisfy({ !$0.isEmpty && $0.count <= 4000 }) else {
            finish(
                HelperResponse(
                    ok: false,
                    status: "error",
                    translations: nil,
                    error: "translation request is too large"
                ),
                outputURL: outputURL
            )
            return
        }
        runTranslationTask(outputURL: outputURL) { session in
            let requests = texts.enumerated().map {
                TranslationSession.Request(
                    sourceText: $0.element,
                    clientIdentifier: String($0.offset)
                )
            }
            var lastError: Error?
            var responses: [TranslationSession.Response] = []
            for attempt in 0..<2 {
                do {
                    responses = try await session.translations(from: requests)
                    lastError = nil
                    break
                } catch {
                    lastError = error
                    if attempt == 0 {
                        try? await Task.sleep(nanoseconds: 500_000_000)
                    }
                }
            }
            if let lastError {
                throw lastError
            }
            let byID = Dictionary(
                uniqueKeysWithValues: responses.compactMap { response in
                    response.clientIdentifier.map { ($0, response.targetText) }
                }
            )
            let translated = try texts.indices.map { index -> String in
                guard let value = byID[String(index)] else {
                    throw TranslationHelperError.missingResponse
                }
                return value
            }
            return HelperResponse(
                ok: true,
                status: "installed",
                translations: translated,
                error: nil
            )
        }
    }

    private func prepareLanguagePack(outputURL: URL) async {
        let status = await languageStatus()
        if status == .installed {
            finish(
                HelperResponse(
                    ok: true,
                    status: "installed",
                    translations: nil,
                    error: nil
                ),
                outputURL: outputURL
            )
            return
        }
        guard status == .supported else {
            finish(
                HelperResponse(
                    ok: false,
                    status: statusName(status),
                    translations: nil,
                    error: "this language pair is not supported"
                ),
                outputURL: outputURL
            )
            return
        }
        showPreparationWindow()
        model?.action = { [weak self] session in
            guard let self else { return }
            do {
                try await session.prepareTranslation()
                let updated = await self.languageStatus()
                self.finish(
                    HelperResponse(
                        ok: updated == .installed,
                        status: self.statusName(updated),
                        translations: nil,
                        error: updated == .installed ? nil : "language pack is not installed"
                    ),
                    outputURL: outputURL
                )
            } catch {
                self.finish(
                    HelperResponse(
                        ok: false,
                        status: "error",
                        translations: nil,
                        error: "language pack preparation failed"
                    ),
                    outputURL: outputURL
                )
            }
        }
        model?.configuration.invalidate()
    }

    private func runTranslationTask(
        outputURL: URL,
        operation: @escaping (TranslationSession) async throws -> HelperResponse
    ) {
        showTranslationWindow()
        model?.action = { [weak self] session in
            guard let self else { return }
            do {
                self.finish(try await operation(session), outputURL: outputURL)
            } catch {
                let status = await self.languageStatus()
                let failedStatus = status == .installed ? "error" : self.statusName(status)
                self.finish(
                    HelperResponse(
                        ok: false,
                        status: failedStatus,
                        translations: nil,
                        error: status == .supported
                            ? "language pack is not installed"
                            : "translation failed"
                    ),
                    outputURL: outputURL
                )
            }
        }
        model?.configuration.invalidate()
    }

    private func makeWindow(showPreparationLabel: Bool) {
        let model = HelperModel()
        self.model = model
        let content: NSView
        if showPreparationLabel {
            content = NSHostingView(
                rootView: VStack(spacing: 6) {
                    Text("准备中英翻译语言包")
                        .font(.headline)
                    Text("如有系统提示，请允许下载。完成后此窗口会自动关闭。")
                        .font(.caption)
                        .foregroundStyle(.secondary)
                }
                .frame(width: 340, height: 72)
                .background(Color(nsColor: .windowBackgroundColor))
                .overlay {
                    HelperView(model: model).frame(width: 1, height: 1)
                }
            )
        } else {
            content = NSHostingView(rootView: HelperView(model: model))
        }
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: showPreparationLabel ? 340 : 1,
                                height: showPreparationLabel ? 72 : 1),
            styleMask: showPreparationLabel ? [.titled] : [.borderless],
            backing: .buffered,
            defer: false
        )
        window.title = "群脉翻译"
        window.isReleasedWhenClosed = false
        window.level = .floating
        window.contentView = content
        window.center()
        window.orderFrontRegardless()
        self.window = window
    }

    private func showPreparationWindow() {
        makeWindow(showPreparationLabel: true)
    }

    private func showTranslationWindow() {
        makeWindow(showPreparationLabel: false)
    }

    private func statusName(_ status: LanguageAvailability.Status) -> String {
        switch status {
        case .installed:
            return "installed"
        case .supported:
            return "supported"
        case .unsupported:
            return "unsupported"
        @unknown default:
            return "unknown"
        }
    }

    private func finish(_ response: HelperResponse, outputURL: URL?) {
        guard !hasFinished else { return }
        hasFinished = true
        if let outputURL {
            do {
                let data = try JSONEncoder().encode(response)
                try data.write(to: outputURL, options: .atomic)
            } catch {
                fputs("failed to write translation helper response\n", stderr)
            }
        }
        NSApp.terminate(nil)
    }
}

private enum TranslationHelperError: Error {
    case missingResponse
}

@main
private struct TranslationHelperApp {
    @MainActor
    static func main() {
        let app = NSApplication.shared
        let delegate = AppDelegate()
        app.setActivationPolicy(.accessory)
        app.delegate = delegate
        withExtendedLifetime(delegate) {
            app.run()
        }
    }
}
