# typed: false
# frozen_string_literal: true

class KafscaleCli < Formula
  desc "Command line tool for KafScale"
  homepage "https://kafscale.io"
  version "2.2.0"
  license "Apache-2.0"

  on_macos do
    if Hardware::CPU.intel?
      url "https://github.com/KafScale/platform/releases/download/v2.2.0/kafscale-cli_v2.2.0_darwin_amd64.tar.gz"
      sha256 "d5386aec16054d00cf398a68b51650ecccc3eb296af619b7b450d971c35571bf"

      define_method(:install) do
        bin.install "kafscale-cli"
      end
    end
    if Hardware::CPU.arm?
      url "https://github.com/KafScale/platform/releases/download/v2.2.0/kafscale-cli_v2.2.0_darwin_arm64.tar.gz"
      sha256 "45ac0ea7dbf7e85020972ff907648fb5d67b7971f3d706fabccfeeb8cf5789e0"

      define_method(:install) do
        bin.install "kafscale-cli"
      end
    end
  end

  on_linux do
    if Hardware::CPU.intel? && Hardware::CPU.is_64_bit?
      url "https://github.com/KafScale/platform/releases/download/v2.2.0/kafscale-cli_v2.2.0_linux_amd64.tar.gz"
      sha256 "5a572a3be2f8166d71bd3b6a0c775be4d905033d95b977c8ddce4b082b312f5a"

      define_method(:install) do
        bin.install "kafscale-cli"
      end
    end
    if Hardware::CPU.arm? && Hardware::CPU.is_64_bit?
      url "https://github.com/KafScale/platform/releases/download/v2.2.0/kafscale-cli_v2.2.0_linux_arm64.tar.gz"
      sha256 "ef62dded4f115097803d7562fab429fc97aaa22bcd753995df1158866ba5b6bb"

      define_method(:install) do
        bin.install "kafscale-cli"
      end
    end
  end

  test do
    system "#{bin}/kafscale-cli", "--version"
  end
end
