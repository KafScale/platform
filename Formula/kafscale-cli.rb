# typed: false
# frozen_string_literal: true

class KafscaleCli < Formula
  desc "Command line tool for KafScale"
  homepage "https://kafscale.io"
  version "2.3.1"
  license "Apache-2.0"

  on_macos do
    if Hardware::CPU.intel?
      url "https://github.com/KafScale/platform/releases/download/v2.3.1/kafscale-cli_v2.3.1_darwin_amd64.tar.gz"
      sha256 "3ce807fb2388dd3e3483c41ea90a5ed28458fe04e65910df0376ae691e2ad2fe"

      define_method(:install) do
        bin.install "kafscale-cli"
      end
    end
    if Hardware::CPU.arm?
      url "https://github.com/KafScale/platform/releases/download/v2.3.1/kafscale-cli_v2.3.1_darwin_arm64.tar.gz"
      sha256 "7295f84f93716c7e294eb3f57c8e33f88f25dd221d949dfca159899de0e00c77"

      define_method(:install) do
        bin.install "kafscale-cli"
      end
    end
  end

  on_linux do
    if Hardware::CPU.intel? && Hardware::CPU.is_64_bit?
      url "https://github.com/KafScale/platform/releases/download/v2.3.1/kafscale-cli_v2.3.1_linux_amd64.tar.gz"
      sha256 "38b9d2be835f1022d556b82080ffde542626f5b4c99007bb9905e275503e1b69"

      define_method(:install) do
        bin.install "kafscale-cli"
      end
    end
    if Hardware::CPU.arm? && Hardware::CPU.is_64_bit?
      url "https://github.com/KafScale/platform/releases/download/v2.3.1/kafscale-cli_v2.3.1_linux_arm64.tar.gz"
      sha256 "3b75cd63088b9bd94c1f12521f7e821af07d55174296c95b24ddbc3ee6eda2ef"

      define_method(:install) do
        bin.install "kafscale-cli"
      end
    end
  end

  test do
    system "#{bin}/kafscale-cli", "--version"
  end
end
