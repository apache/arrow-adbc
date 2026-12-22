/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using System;
using System.IO;
using System.Runtime.InteropServices;
using Apache.Arrow.Adbc.DriverManager;
using Xunit;

namespace Apache.Arrow.Adbc.Tests.DriverManager
{
    [Collection(DriverManagerSecurityCollection.Name)]
    public class UserConfigDirectoryTests
    {
        [Theory]
        [InlineData("Drivers", "Drivers", "drivers")]
        [InlineData("Profiles", "Profiles", "profiles")]
        public void Windows_UsesLocalAppData(string windowsSubdir, string osxSubdir, string unixSubdir)
        {
            string localAppData = Path.Combine("base", "Local");
            string result = AdbcDriverManager.GetUserConfigSubdirectory(
                isWindows: true,
                isOsx: false,
                localAppData: localAppData,
                userProfile: Path.Combine("base", "Home"),
                xdgConfigHome: Path.Combine("base", "Xdg"),
                windowsSubdir,
                osxSubdir,
                unixSubdir);

            Assert.Equal(Path.Combine(localAppData, "ADBC", windowsSubdir), result);
        }

        [Theory]
        [InlineData(null)]
        [InlineData("")]
        public void Windows_EmptyLocalAppData_ReturnsEmpty(string? localAppData)
        {
            string result = AdbcDriverManager.GetUserConfigSubdirectory(
                isWindows: true,
                isOsx: false,
                localAppData: localAppData,
                userProfile: Path.Combine("base", "Home"),
                xdgConfigHome: Path.Combine("base", "Xdg"),
                "Drivers",
                "Drivers",
                "drivers");

            Assert.Equal(string.Empty, result);
        }

        [Theory]
        [InlineData("Drivers", "Drivers", "drivers")]
        [InlineData("Profiles", "Profiles", "profiles")]
        public void MacOs_UsesLibraryApplicationSupport(string windowsSubdir, string osxSubdir, string unixSubdir)
        {
            string home = Path.Combine("base", "Home");
            string result = AdbcDriverManager.GetUserConfigSubdirectory(
                isWindows: false,
                isOsx: true,
                localAppData: Path.Combine("base", "Local"),
                userProfile: home,
                xdgConfigHome: Path.Combine("base", "Xdg"),
                windowsSubdir,
                osxSubdir,
                unixSubdir);

            Assert.Equal(Path.Combine(home, "Library", "Application Support", "ADBC", osxSubdir), result);
        }

        [Theory]
        [InlineData(null)]
        [InlineData("")]
        public void MacOs_EmptyUserProfile_ReturnsEmpty(string? userProfile)
        {
            string result = AdbcDriverManager.GetUserConfigSubdirectory(
                isWindows: false,
                isOsx: true,
                localAppData: Path.Combine("base", "Local"),
                userProfile: userProfile,
                xdgConfigHome: Path.Combine("base", "Xdg"),
                "Profiles",
                "Profiles",
                "profiles");

            Assert.Equal(string.Empty, result);
        }

        [Theory]
        [InlineData("Drivers", "Drivers", "drivers", null)]
        [InlineData("Drivers", "Drivers", "drivers", "")]
        [InlineData("Profiles", "Profiles", "profiles", null)]
        [InlineData("Profiles", "Profiles", "profiles", "")]
        public void Linux_XdgConfigHomeSet_UsesXdgConfigHome(
            string windowsSubdir,
            string osxSubdir,
            string unixSubdir,
            string? userProfile)
        {
            string xdg = Path.Combine("base", "xdg-config");
            string result = AdbcDriverManager.GetUserConfigSubdirectory(
                isWindows: false,
                isOsx: false,
                localAppData: Path.Combine("base", "Local"),
                userProfile: userProfile,
                xdgConfigHome: xdg,
                windowsSubdir,
                osxSubdir,
                unixSubdir);

            Assert.Equal(Path.Combine(xdg, "adbc", unixSubdir), result);
        }

        [Theory]
        [InlineData("Drivers", "Drivers", "drivers", null)]
        [InlineData("Drivers", "Drivers", "drivers", "")]
        [InlineData("Profiles", "Profiles", "profiles", null)]
        [InlineData("Profiles", "Profiles", "profiles", "")]
        public void Linux_XdgConfigHomeUnsetOrEmpty_FallsBackToDotConfig(
            string windowsSubdir,
            string osxSubdir,
            string unixSubdir,
            string? xdgConfigHome)
        {
            string home = Path.Combine("base", "home");
            string result = AdbcDriverManager.GetUserConfigSubdirectory(
                isWindows: false,
                isOsx: false,
                localAppData: Path.Combine("base", "Local"),
                userProfile: home,
                xdgConfigHome: xdgConfigHome,
                windowsSubdir,
                osxSubdir,
                unixSubdir);

            Assert.Equal(Path.Combine(home, ".config", "adbc", unixSubdir), result);
        }

        [Theory]
        [InlineData(null, null)]
        [InlineData("", "")]
        public void Linux_EmptyXdgAndUserProfile_ReturnsEmpty(string? xdgConfigHome, string? userProfile)
        {
            string result = AdbcDriverManager.GetUserConfigSubdirectory(
                isWindows: false,
                isOsx: false,
                localAppData: Path.Combine("base", "Local"),
                userProfile: userProfile,
                xdgConfigHome: xdgConfigHome,
                "Drivers",
                "Drivers",
                "drivers");

            Assert.Equal(string.Empty, result);
        }

        [Fact]
        public void CurrentPlatform_MatchesSpec()
        {
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                string localAppData = Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData);
                string expectedDrivers = string.IsNullOrEmpty(localAppData)
                    ? string.Empty
                    : Path.Combine(localAppData, "ADBC", "Drivers");
                string expectedProfiles = string.IsNullOrEmpty(localAppData)
                    ? string.Empty
                    : Path.Combine(localAppData, "ADBC", "Profiles");

                Assert.Equal(expectedDrivers, AdbcDriverManager.GetUserDriverDirectory());
                Assert.Equal(expectedProfiles, FilesystemProfileProvider.GetUserProfileDirectory());
            }
            else if (RuntimeInformation.IsOSPlatform(OSPlatform.OSX))
            {
                string home = Environment.GetFolderPath(Environment.SpecialFolder.UserProfile);
                string expectedDrivers = string.IsNullOrEmpty(home)
                    ? string.Empty
                    : Path.Combine(home, "Library", "Application Support", "ADBC", "Drivers");
                string expectedProfiles = string.IsNullOrEmpty(home)
                    ? string.Empty
                    : Path.Combine(home, "Library", "Application Support", "ADBC", "Profiles");

                Assert.Equal(expectedDrivers, AdbcDriverManager.GetUserDriverDirectory());
                Assert.Equal(expectedProfiles, FilesystemProfileProvider.GetUserProfileDirectory());
            }
            else
            {
                string? originalXdg = Environment.GetEnvironmentVariable("XDG_CONFIG_HOME");
                try
                {
                    string customXdg = Path.Combine(Path.GetTempPath(), "adbc-xdg-test");
                    Environment.SetEnvironmentVariable("XDG_CONFIG_HOME", customXdg);
                    Assert.Equal(Path.Combine(customXdg, "adbc", "drivers"), AdbcDriverManager.GetUserDriverDirectory());
                    Assert.Equal(Path.Combine(customXdg, "adbc", "profiles"), FilesystemProfileProvider.GetUserProfileDirectory());

                    Environment.SetEnvironmentVariable("XDG_CONFIG_HOME", string.Empty);
                    string home = Environment.GetFolderPath(Environment.SpecialFolder.UserProfile);
                    string expectedDrivers = string.IsNullOrEmpty(home)
                        ? string.Empty
                        : Path.Combine(home, ".config", "adbc", "drivers");
                    string expectedProfiles = string.IsNullOrEmpty(home)
                        ? string.Empty
                        : Path.Combine(home, ".config", "adbc", "profiles");

                    Assert.Equal(expectedDrivers, AdbcDriverManager.GetUserDriverDirectory());
                    Assert.Equal(expectedProfiles, FilesystemProfileProvider.GetUserProfileDirectory());
                }
                finally
                {
                    Environment.SetEnvironmentVariable("XDG_CONFIG_HOME", originalXdg);
                }
            }
        }
    }
}
