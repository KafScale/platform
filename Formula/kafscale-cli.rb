# typed: false
# frozen_string_literal: true

class KafscaleCli < Formula
  desc "Command line tool for KafScale"
  homepage "https://kafscale.io"
  version "2.3.0"
  license "Apache-2.0"

  on_macos do
    if Hardware::CPU.intel?
      url "https://github.com/KafScale/platform/releases/download/v2.3.0/kafscale-cli_v2.3.0_darwin_amd64.tar.gz"
      sha256 "dbca28e1b1d2db6acae84a432ac4270134a27ad4603e13a7fc34c72b5de518ec"

      define_method(:install) do
        bin.install "kafscale-cli"
      end
    end
    if Hardware::CPU.arm?
      url "https://github.com/KafScale/platform/releases/download/v2.3.0/kafscale-cli_v2.3.0_darwin_arm64.tar.gz"
      sha256 "fb9afcc1573e0a4e04e0266628f876401d3d6437834902f04822421e9f5ea56d"

      define_method(:install) do
        bin.install "kafscale-cli"
      end
    end
  end

  on_linux do
    if Hardware::CPU.intel? && Hardware::CPU.is_64_bit?
      url "https://github.com/KafScale/platform/releases/download/v2.3.0/kafscale-cli_v2.3.0_linux_amd64.tar.gz"
      sha256 "06058849ab82a084d8f8f6f977b668f0c6a48449d22651ec96db3762ee6193a0"

      define_method(:install) do
        bin.install "kafscale-cli"
      end
    end
    if Hardware::CPU.arm? && Hardware::CPU.is_64_bit?
      url "https://github.com/KafScale/platform/releases/download/v2.3.0/kafscale-cli_v2.3.0_linux_arm64.tar.gz"
      sha256 "19e4c5faa3699119b21bf57aac776b98f6190c6cc59acee402334c50835f7e2b"

      define_method(:install) do
        bin.install "kafscale-cli"
      end
    end
  end

  test do
    system "#{bin}/kafscale-cli", "--version"
  end
end
