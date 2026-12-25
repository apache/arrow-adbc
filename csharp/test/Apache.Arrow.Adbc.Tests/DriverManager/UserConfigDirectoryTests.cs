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
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using Apache.Arrow.Adbc.DriverManager;
using Xunit;

namespace Apache.Arrow.Adbc.Tests.DriverManager
{
    [Collection(DriverManagerSecurityCollection.Name)]
    public class UserConfigDirectoryTests : IDisposable
    {
        private readonly List<string> _tempDirs = new List<string>();

        private static string NativeScheme =>
#if NETFRAMEWORK
            "netfx:";
#else
            "dotnet:";
#endif

        public void Dispose()
        {
            foreach (string dir in _tempDirs)
            {
                try
                {
                    if (Directory.Exists(dir))
                        Directory.Delete(dir, recursive: true);
                }
                catch
                {
                }
            }
        }

        private string CreateTempDir()
        {
            string dir = Path.Combine(Path.GetTempPath(), "adbc_ucd_" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            _tempDirs.Add(dir);
            return dir;
        }

        private static void WriteManagedManifest(string directory, string driverName, Type driverType)
        {
            string assemblyPath = typeof(FakeAdbcDriver).Assembly.Location.Replace("\\", "\\\\");
            string toml =
                "manifest_version = 1\n" +
                "\n[Driver]\n" +
                "entrypoint = \"" + NativeScheme + driverType.FullName + "\"\n" +
                "shared = \"" + assemblyPath + "\"\n";
            File.WriteAllText(Path.Combine(directory, driverName + ".toml"), toml);
        }

        [Theory]
        [InlineData("Drivers", "drivers", false)]
        [InlineData("Profiles", "profiles", true)]
        public void Windows_ReturnsLocalAppDataThenLegacyAppData(
            string titledSubdir,
            string unixSubdir,
            bool includeMacOsLegacyFallback)
        {
            string localAppData = Path.Combine("base", "Local");
            string appData = Path.Combine("base", "Roaming");

            IReadOnlyList<string> dirs = AdbcDriverManager.GetUserConfigDirectories(
                isWindows: true,
                isOsx: false,
                localAppData: localAppData,
                appData: appData,
                userProfile: Path.Combine("base", "Home"),
                xdgConfigHome: Path.Combine("base", "Xdg"),
                titledSubdir,
                unixSubdir,
                includeMacOsLegacyFallback);

            Assert.Equal(
                new[]
                {
                    Path.Combine(localAppData, "ADBC", titledSubdir),
                    Path.Combine(appData, "adbc", unixSubdir),
                },
                dirs);
        }

        [Fact]
        public void Windows_MissingLocalOrAppData_OmitsEmptyEntries()
        {
            string localAppData = Path.Combine("base", "Local");
            string appData = Path.Combine("base", "Roaming");

            Assert.Equal(
                new[] { Path.Combine(appData, "adbc", "drivers") },
                AdbcDriverManager.GetUserConfigDirectories(
                    isWindows: true, isOsx: false, localAppData: null, appData: appData,
                    userProfile: null, xdgConfigHome: null, "Drivers", "drivers", false));

            Assert.Equal(
                new[] { Path.Combine(localAppData, "ADBC", "Profiles") },
                AdbcDriverManager.GetUserConfigDirectories(
                    isWindows: true, isOsx: false, localAppData: localAppData, appData: "",
                    userProfile: null, xdgConfigHome: null, "Profiles", "profiles", true));

            Assert.Empty(
                AdbcDriverManager.GetUserConfigDirectories(
                    isWindows: true, isOsx: false, localAppData: "", appData: null,
                    userProfile: Path.Combine("base", "Home"), xdgConfigHome: null, "Drivers", "drivers", false));
        }

        [Fact]
        public void MacOs_Drivers_ReturnsOnlyLibraryApplicationSupport()
        {
            string home = Path.Combine("base", "Home");

            IReadOnlyList<string> dirs = AdbcDriverManager.GetUserConfigDirectories(
                isWindows: false,
                isOsx: true,
                localAppData: Path.Combine("base", "Local"),
                appData: Path.Combine("base", "Roaming"),
                userProfile: home,
                xdgConfigHome: Path.Combine("base", "Xdg"),
                "Drivers",
                "drivers",
                includeMacOsLegacyFallback: false);

            Assert.Equal(
                new[] { Path.Combine(home, "Library", "Application Support", "ADBC", "Drivers") },
                dirs);
        }

        [Fact]
        public void MacOs_Profiles_ReturnsLibraryApplicationSupportThenLegacyDotConfig()
        {
            string home = Path.Combine("base", "Home");

            IReadOnlyList<string> dirs = AdbcDriverManager.GetUserConfigDirectories(
                isWindows: false,
                isOsx: true,
                localAppData: Path.Combine("base", "Local"),
                appData: Path.Combine("base", "Roaming"),
                userProfile: home,
                xdgConfigHome: Path.Combine("base", "Xdg"),
                "Profiles",
                "profiles",
                includeMacOsLegacyFallback: true);

            Assert.Equal(
                new[]
                {
                    Path.Combine(home, "Library", "Application Support", "ADBC", "Profiles"),
                    Path.Combine(home, ".config", "adbc", "profiles"),
                },
                dirs);
        }

        [Theory]
        [InlineData(null)]
        [InlineData("")]
        public void MacOs_EmptyUserProfile_ReturnsEmpty(string? userProfile)
        {
            Assert.Empty(
                AdbcDriverManager.GetUserConfigDirectories(
                    isWindows: false, isOsx: true, localAppData: Path.Combine("base", "Local"),
                    appData: Path.Combine("base", "Roaming"), userProfile: userProfile,
                    xdgConfigHome: Path.Combine("base", "Xdg"), "Profiles", "profiles", true));
        }

        [Theory]
        [InlineData("Drivers", "drivers", false)]
        [InlineData("Profiles", "profiles", true)]
        public void Linux_XdgConfigHomeSet_ReturnsXdgThenLegacyDotConfig(
            string titledSubdir,
            string unixSubdir,
            bool includeMacOsLegacyFallback)
        {
            string xdg = Path.Combine("base", "xdg-config");
            string home = Path.Combine("base", "home");

            IReadOnlyList<string> dirs = AdbcDriverManager.GetUserConfigDirectories(
                isWindows: false,
                isOsx: false,
                localAppData: Path.Combine("base", "Local"),
                appData: Path.Combine("base", "Roaming"),
                userProfile: home,
                xdgConfigHome: xdg,
                titledSubdir,
                unixSubdir,
                includeMacOsLegacyFallback);

            Assert.Equal(
                new[]
                {
                    Path.Combine(xdg, "adbc", unixSubdir),
                    Path.Combine(home, ".config", "adbc", unixSubdir),
                },
                dirs);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void Linux_XdgConfigHomeMatchesDotConfig_Deduplicates(bool trailingSeparator)
        {
            string home = Path.Combine("base", "home");
            string dotConfig = Path.Combine(home, ".config");
            string xdg = trailingSeparator ? dotConfig + Path.DirectorySeparatorChar : dotConfig;

            IReadOnlyList<string> dirs = AdbcDriverManager.GetUserConfigDirectories(
                isWindows: false,
                isOsx: false,
                localAppData: null,
                appData: null,
                userProfile: home,
                xdgConfigHome: xdg,
                "Drivers",
                "drivers",
                includeMacOsLegacyFallback: false);

            Assert.Single(dirs);
            Assert.Equal(Path.Combine(home, ".config", "adbc", "drivers"), dirs[0]);
        }

        [Theory]
        [InlineData(null)]
        [InlineData("")]
        public void Linux_XdgConfigHomeUnsetOrEmpty_ReturnsOnlyDotConfig(string? xdgConfigHome)
        {
            string home = Path.Combine("base", "home");

            Assert.Equal(
                new[] { Path.Combine(home, ".config", "adbc", "profiles") },
                AdbcDriverManager.GetUserConfigDirectories(
                    isWindows: false, isOsx: false, localAppData: null, appData: null,
                    userProfile: home, xdgConfigHome: xdgConfigHome, "Profiles", "profiles", true));
        }

        [Theory]
        [InlineData(null)]
        [InlineData("")]
        public void Linux_XdgConfigHomeSetWithEmptyUserProfile_ReturnsOnlyXdg(string? userProfile)
        {
            string xdg = Path.Combine("base", "xdg-config");

            Assert.Equal(
                new[] { Path.Combine(xdg, "adbc", "drivers") },
                AdbcDriverManager.GetUserConfigDirectories(
                    isWindows: false, isOsx: false, localAppData: null, appData: null,
                    userProfile: userProfile, xdgConfigHome: xdg, "Drivers", "drivers", false));
        }

        [Theory]
        [InlineData(null, null)]
        [InlineData("", "")]
        public void Linux_EmptyXdgAndUserProfile_ReturnsEmpty(string? xdgConfigHome, string? userProfile)
        {
            Assert.Empty(
                AdbcDriverManager.GetUserConfigDirectories(
                    isWindows: false, isOsx: false, localAppData: Path.Combine("base", "Local"),
                    appData: Path.Combine("base", "Roaming"), userProfile: userProfile,
                    xdgConfigHome: xdgConfigHome, "Drivers", "drivers", false));
        }

        [Fact]
        public void BuildSearchDirectories_PlacesUserFallbackAfterNewAndBeforeSystem()
        {
            string newUserDir = Path.Combine("base", "new-drivers");
            string legacyUserDir = Path.Combine("base", "legacy-drivers");

            List<string> dirs = AdbcDriverManager.BuildSearchDirectories(
                AdbcLoadFlags.SearchUser | AdbcLoadFlags.SearchSystem,
                additionalSearchPathList: null,
                new[] { newUserDir, legacyUserDir }).ToList();

            Assert.True(dirs.Count >= 2);
            Assert.Equal(newUserDir, dirs[0]);
            Assert.Equal(legacyUserDir, dirs[1]);
            if (dirs.Count > 2)
            {
                Assert.NotEqual(newUserDir, dirs[2]);
                Assert.NotEqual(legacyUserDir, dirs[2]);
            }
        }

        [Fact]
        public void BuildSearchDirectories_WithoutSearchUser_ExcludesNewAndLegacyUserDirs()
        {
            string newUserDir = Path.Combine("base", "new-drivers");
            string legacyUserDir = Path.Combine("base", "legacy-drivers");

            List<string> dirs = AdbcDriverManager.BuildSearchDirectories(
                AdbcLoadFlags.SearchSystem,
                additionalSearchPathList: null,
                new[] { newUserDir, legacyUserDir }).ToList();

            Assert.DoesNotContain(newUserDir, dirs);
            Assert.DoesNotContain(legacyUserDir, dirs);
        }

        [Fact]
        public void ProfileProvider_NewDirectoryWinsOverLegacyFallback()
        {
            string newDir = CreateTempDir();
            string legacyDir = CreateTempDir();

            File.WriteAllText(Path.Combine(newDir, "sample.toml"), "profile_version = 1\ndriver = \"new_driver\"\n");
            File.WriteAllText(Path.Combine(legacyDir, "sample.toml"), "profile_version = 1\ndriver = \"legacy_driver\"\n");

            FilesystemProfileProvider provider = new FilesystemProfileProvider();
            ConnectionProfile? profile = provider.GetProfile("sample", null, new[] { newDir, legacyDir });

            Assert.NotNull(profile);
            Assert.Equal("new_driver", profile!.DriverName);
        }

        [Fact]
        public void ProfileProvider_FindsProfileOnlyInLegacyDirectory()
        {
            string newDir = CreateTempDir();
            string legacyDir = CreateTempDir();

            File.WriteAllText(Path.Combine(legacyDir, "legacy_only.toml"), "profile_version = 1\ndriver = \"legacy_driver\"\n");

            FilesystemProfileProvider provider = new FilesystemProfileProvider();
            ConnectionProfile? profile = provider.GetProfile("legacy_only", null, new[] { newDir, legacyDir });

            Assert.NotNull(profile);
            Assert.Equal("legacy_driver", profile!.DriverName);
        }

        [Fact]
        public void FindLoadDriver_NewDirectoryWinsOverLegacyFallback()
        {
            string newDir = CreateTempDir();
            string legacyDir = CreateTempDir();

            WriteManagedManifest(newDir, "precedence_driver", typeof(FakeAdbcDriver));
            WriteManagedManifest(legacyDir, "precedence_driver", typeof(FakeTypedAdbcDriver));

            using AdbcDriver driver = AdbcDriverManager.FindLoadDriver(
                "precedence_driver",
                entrypoint: null,
                AdbcLoadFlags.SearchUser,
                additionalSearchPathList: null,
                new[] { newDir, legacyDir });

            Assert.Equal(typeof(FakeAdbcDriver).FullName, driver.GetType().FullName);
        }

        [Fact]
        public void FindLoadDriver_FindsDriverOnlyInLegacyDirectory_RespectsSearchUserFlag()
        {
            string newDir = CreateTempDir();
            string legacyDir = CreateTempDir();

            WriteManagedManifest(legacyDir, "legacy_only_driver", typeof(FakeTypedAdbcDriver));

            using (AdbcDriver driver = AdbcDriverManager.FindLoadDriver(
                "legacy_only_driver",
                entrypoint: null,
                AdbcLoadFlags.SearchUser,
                additionalSearchPathList: null,
                new[] { newDir, legacyDir }))
            {
                Assert.Equal(typeof(FakeTypedAdbcDriver).FullName, driver.GetType().FullName);
            }

            AdbcException ex = Assert.Throws<AdbcException>(() =>
                AdbcDriverManager.FindLoadDriver(
                    "legacy_only_driver",
                    entrypoint: null,
                    AdbcLoadFlags.None,
                    additionalSearchPathList: null,
                    new[] { newDir, legacyDir }));
            Assert.Equal(AdbcStatusCode.NotFound, ex.Status);
        }

        [Fact]
        public void CurrentPlatform_EnvironmentWiring()
        {
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows) || RuntimeInformation.IsOSPlatform(OSPlatform.OSX))
            {
                IReadOnlyList<string> driverDirs = AdbcDriverManager.GetUserDriverDirectories();
                IReadOnlyList<string> profileDirs = AdbcDriverManager.GetUserProfileDirectories();

                Assert.NotEmpty(driverDirs);
                Assert.NotEmpty(profileDirs);
                Assert.EndsWith("Drivers", driverDirs[0], StringComparison.OrdinalIgnoreCase);
                Assert.Contains("adbc", driverDirs[0], StringComparison.OrdinalIgnoreCase);
                Assert.EndsWith("Profiles", profileDirs[0], StringComparison.OrdinalIgnoreCase);
                Assert.Contains("adbc", profileDirs[0], StringComparison.OrdinalIgnoreCase);
            }
            else
            {
                string? originalXdg = Environment.GetEnvironmentVariable("XDG_CONFIG_HOME");
                try
                {
                    string customXdg = Path.Combine(Path.GetTempPath(), "adbc-xdg-test");
                    Environment.SetEnvironmentVariable("XDG_CONFIG_HOME", customXdg);

                    IReadOnlyList<string> driverDirs = AdbcDriverManager.GetUserDriverDirectories();
                    IReadOnlyList<string> profileDirs = AdbcDriverManager.GetUserProfileDirectories();

                    Assert.Equal(Path.Combine(customXdg, "adbc", "drivers"), driverDirs[0]);
                    Assert.Equal(Path.Combine(customXdg, "adbc", "profiles"), profileDirs[0]);
                }
                finally
                {
                    Environment.SetEnvironmentVariable("XDG_CONFIG_HOME", originalXdg);
                }
            }
        }
    }
}
